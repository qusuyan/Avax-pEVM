package repack

import (
	"fmt"
	"math/bits"
	"sort"
)

// This file holds the cross-worker tunable policy's interval-scheduling state
// and primitives — the block under construction (crossBlockState), its
// per-worker schedules (crossQueueState), the gap searches (findGap /
// findValGap), and their small helpers. They are used only by
// CrossWorkerTunablePolicy (and its tests, and the seal probe that replays its
// decisions). The primitives genuinely shared with the other schedule-emitting
// policy (ConflictAwarePolicy) — validationGasPerTx, resolveValCollisions,
// scheduleFromBlock — live in schedule_common.go.

// A transaction's gas is split in two for scheduling
// (doc/deferred_sstore_worker_gas_design.md):
//
//   - clock gas advances the clock of the worker that executes it, and is what
//     an execution task takes up on the worker's queue;
//   - deferred gas is charged by the deterministic executors against the
//     worker's gas limit without advancing its clock.
//
// The two together are the gas the transaction uses.

// queueEntry is one placed task footprint on a worker's gas clock, a half-open
// interval `[startGas, endGas)`. Gaps between adjacent entries are slack the
// executor's Rule 1 advances through silently.
type queueEntry struct {
	startGas uint64
	endGas   uint64
	// txGasLimit and deferredGas describe an execution task's transaction: its
	// gas limit and its deferred gas. Both are zero for a validation task.
	txGasLimit  uint64
	deferredGas uint64

	// The two fields below are kept by crossQueueState.insertTask, so that a
	// gap search can read them instead of adding up the queue's tasks.

	// deferredBefore is the deferred gas of the tasks before this one on the
	// queue: how far the gas limit has been lowered when this task starts.
	deferredBefore uint64
	// reservedFrom is the highest point that this task or any task after it
	// needs the gas limit to stay above: the maximum, over those execution
	// tasks, of startGas + txGasLimit + deferredBefore. Zero if none of them
	// is an execution task. A new task placed before this one may lower the
	// gas limit no further than to there.
	reservedFrom uint64
}

// execRequest is what a candidate's execution task needs from a worker.
type execRequest struct {
	clockGas    uint64 // how far the task advances the worker's clock
	deferredGas uint64 // lowers the worker's gas limit without advancing its clock
	txGasLimit  uint64 // the transaction's gas limit, which has to fit below the worker's gas limit from where the task starts
}

// crossQueueState is the per-worker schedule. tasks is sorted ascending by
// startGas with no overlapping entries; tasks are added with insertTask only,
// which also keeps the queue's gas totals and the tasks' deferredBefore and
// reservedFrom.
// isFull marks a queue that cannot host the
// current candidate's worst-case reservation at or above its applicable floor;
// when every queue is marked full the policy emits the current block.
type crossQueueState struct {
	workerID int
	tasks    []queueEntry
	isFull   bool
	// deferredGas is the deferred gas of all of the execution tasks on the
	// queue. It does not depend on the order the tasks are in.
	deferredGas uint64
	// busyGas is the clock gas that the queue's tasks take up.
	busyGas uint64
}

// maxEnd is the highest endGas across the queue's tasks (zero for an empty
// queue): where the worker's clock ends.
func (q *crossQueueState) maxEnd() uint64 {
	if len(q.tasks) == 0 {
		return 0
	}
	return q.tasks[len(q.tasks)-1].endGas
}

// idleGas is the clock gas below the end of the queue's last task that no
// task takes up: the gaps between its tasks.
func (q *crossQueueState) idleGas() uint64 {
	return q.maxEnd() - q.busyGas
}

// reservedTo is the highest point that any execution task on the queue needs
// the gas limit to stay above (see queueEntry.reservedFrom); zero if the queue
// has none.
func (q *crossQueueState) reservedTo() uint64 {
	if len(q.tasks) == 0 {
		return 0
	}
	return q.tasks[0].reservedFrom
}

// insertTask inserts a task into a queue's sorted task list and brings the
// queue's deferred gas and the tasks' deferredBefore and reservedFrom up to
// date. Non-overlap with neighbours is enforced via an assertion: the policy
// only inserts what a gap search returned, and the seal probe what a policy
// emitted, so an overlap is a bug in the caller.
func (q *crossQueueState) insertTask(entry queueEntry) {
	startGas, endGas := entry.startGas, entry.endGas
	at := sort.Search(len(q.tasks), func(i int) bool {
		return q.tasks[i].startGas >= startGas
	})
	if at > 0 && q.tasks[at-1].endGas > startGas {
		panic(fmt.Sprintf("crossQueueState.insertTask: overlap with prior entry %+v at insert %+v", q.tasks[at-1], entry))
	}
	if at < len(q.tasks) && q.tasks[at].startGas < endGas {
		panic(fmt.Sprintf("crossQueueState.insertTask: overlap with next entry %+v at insert %+v", q.tasks[at], entry))
	}
	q.tasks = append(q.tasks, queueEntry{})
	copy(q.tasks[at+1:], q.tasks[at:len(q.tasks)-1])
	q.tasks[at] = entry
	q.deferredGas += entry.deferredGas
	q.busyGas += endGas - startGas

	// deferredBefore is a running sum from the front of the queue, reservedFrom
	// a running maximum from its end.
	var deferredBefore uint64
	for i := range q.tasks {
		q.tasks[i].deferredBefore = deferredBefore
		deferredBefore += q.tasks[i].deferredGas
	}
	var reservedFrom uint64
	for i := len(q.tasks) - 1; i >= 0; i-- {
		if t := &q.tasks[i]; t.txGasLimit != 0 {
			reservedFrom = max(reservedFrom, t.startGas+t.txGasLimit+t.deferredBefore)
		}
		q.tasks[i].reservedFrom = reservedFrom
	}
}

// crossBlockState is the block under construction: every worker's schedule and
// the per-worker gas limit they are held to.
//
// Deferred gas lowers a worker's gas limit when the task that defers it ends,
// which is when the deterministic executors charge it. So the gas limit that a
// task on a queue sees is the queue gas limit less the deferred gas of the
// tasks before it. Every placement keeps, on each queue:
//
//   - each execution task's transaction gas limit below the gas limit that the
//     task sees, from where the task starts;
//   - the end of the last task below the gas limit less all of the queue's
//     deferred gas.
type crossBlockState struct {
	queues []crossQueueState
	// blockGasLimit is the per-worker gas limit of the block: the constraints'
	// gas limit, or wider once an oversized singleton has been placed. The
	// tasks already placed are held to it. A new candidate is placed against
	// its own limit, which is the constraints' unless it is oversized itself.
	blockGasLimit uint64
}

func newCrossBlockState(workers int, gasLimit uint64) crossBlockState {
	b := crossBlockState{queues: make([]crossQueueState, workers), blockGasLimit: gasLimit}
	for i := range b.queues {
		b.queues[i].workerID = i
	}
	return b
}

// findGap finds the lowest `startGas` at or above `lo` at which an execution
// task can be placed on a worker, for a candidate whose queue gas limit is
// queueGasLimit. The placement satisfies ALL of:
//
//	(1) startGas + req.txGasLimit <= queueGasLimit - deferred gas before it
//	    The candidate's transaction gas limit fits below the gas limit as the
//	    tasks before it have lowered it.
//	(2) startGas + req.clockGas <= start of the next task
//	    The task does not overlap the next one on the worker's clock.
//	(3) for every execution task after it:
//	    its startGas + its txGasLimit
//	        <= gas limit - deferred gas before it - req.deferredGas
//	    The candidate's deferred gas lowers the gas limit for the tasks after
//	    it, and their transaction gas limits still have to fit below it.
//	(4) end of the queue's last task
//	        <= gas limit - the queue's deferred gas - req.deferredGas
//	    The clock itself still ends below the gas limit. (1) and (3) do not
//	    imply this when the last task is a validation task, or a
//	    stipend-inflated tx whose clock gas runs past its gas limit.
//
// The candidate is held to queueGasLimit. The tasks already placed are held to
// the block's gas limit, which is wider than that once an oversized singleton
// has widened the block, and which an oversized candidate would widen to its
// own: (3), and (4) where the candidate does not become the last task, are
// checked against the wider of the two.
//
// With nothing deferred these are the rules from before gas was deferred: the
// transaction gas limit fitting above the start, and the footprint fitting
// below the next task or the queue gas limit. Checking the two separately lets
// a stipend-inflated tx still fit a gap that a single worst-case check would
// have falsely refused. Returns the chosen startGas, the idle gap
// `startGas - prevEnd`, and a fit flag.
func (b *crossBlockState) findGap(worker int, lo uint64, req execRequest, queueGasLimit uint64) (uint64, uint64, bool) {
	if req.txGasLimit > queueGasLimit {
		return 0, 0, false
	}
	q := &b.queues[worker]
	tasks := q.tasks
	blockGasLimit := max(b.blockGasLimit, queueGasLimit)
	// (3) and (4) are about the tasks already placed, and placing a candidate
	// that defers nothing changes nothing for them.
	defers := req.deferredGas != 0
	// (4) for the queue's last task as it is now. A candidate above it ends
	// later still, so this refusal holds wherever the candidate would go.
	if defers && q.maxEnd()+q.deferredGas+req.deferredGas > blockGasLimit {
		return 0, 0, false
	}

	// Try the gaps in order, starting with the one before the first task that
	// ends above lo. Gap i is the one before tasks[i]; the last is above every
	// task.
	i := sort.Search(len(tasks), func(j int) bool {
		return tasks[j].endGas > lo
	})
	var prevEnd uint64
	if i > 0 {
		prevEnd = tasks[i-1].endGas
	}
	proposed := lo
	if prevEnd > proposed {
		proposed = prevEnd
	}
	for {
		if i >= len(tasks) {
			// Above every task: all of the queue's deferred gas is before the
			// candidate, there is no task for (2) or (3), and the candidate
			// becomes the last task that (4) is about.
			if proposed+req.txGasLimit+q.deferredGas > queueGasLimit ||
				proposed+req.clockGas+q.deferredGas+req.deferredGas > queueGasLimit {
				return 0, 0, false
			}
			return proposed, proposed - prevEnd, true
		}
		next := &tasks[i]
		// (1). Later gaps start higher with more deferred gas before them, so a
		// failure here is final.
		if proposed+req.txGasLimit+next.deferredBefore > queueGasLimit {
			return 0, 0, false
		}
		// (2), and (3) for the tasks from the next one on.
		if proposed+req.clockGas <= next.startGas &&
			(!defers || next.reservedFrom+req.deferredGas <= blockGasLimit) {
			return proposed, proposed - prevEnd, true
		}
		prevEnd = next.endGas
		proposed = prevEnd
		i++
	}
}

// Stranded gaps.
//
// A gap on a worker's clock can be backfilled only while the execution tasks
// above it have room for the deferred gas of what goes into it: (3) of
// findGap. The room a queue has for that is its slack, the gas limit less the
// highest point that any of its tasks needs the gas limit to stay above. A
// task placed high on a queue with little slack strands the gaps below it:
// nothing that defers gas can go into them any more.
//
// The rules allow such placements. The usual one is a candidate that a
// dependency keeps from starting before a point high on the clock. The worker
// its dependency ran on has no room for it any more, because of the gas
// deferred there; a worker that has deferred less still has, so the candidate
// goes there, far above that worker's last task and with little slack left
// above it. Before gas was deferred every worker had the same limit and such
// a candidate fitted on none.
//
// strandedGas and newlyStrandedGas put a number on what a placement strands,
// so that the policy can decline it
// (CrossWorkerTunableConfig.StrandedGasTolerance). They are estimates, and
// they do not affect which placements are valid.
//
// The slack is the room that (3) leaves, which is not the room at the top of
// the worker: (3) holds each task's whole gas limit, and where gas limits are
// well above the gas used the top of a worker looks free long after the
// reservations have closed it.

// deferredRatio is how much gas a transaction defers for the gas it puts on
// the clock, as a pair of amounts: deferredGas for every clockGas.
type deferredRatio struct {
	deferredGas uint64
	clockGas    uint64
}

// strandedGas estimates how much of a queue's idle clock gas can no longer be
// backfilled, for a queue with idleGas of gaps and slack of room for deferred
// gas.
//
// Backfilling takes a transaction's clock gas out of a gap and its deferred
// gas out of the slack. If what backfills defers at backfill's ratio, the
// slack pays for slack * clockGas / deferredGas of the gaps, and the rest is
// stranded. A ratio that defers nothing strands nothing.
//
// Every gap is counted against the queue's one slack, as if it lay below the
// queue's highest reservation. A gap above that task has more room than that,
// so this errs towards calling gas stranded.
func strandedGas(idleGas, slack uint64, backfill deferredRatio) uint64 {
	if backfill.deferredGas == 0 {
		return 0
	}
	hi, lo := bits.Mul64(slack, backfill.clockGas)
	if hi >= backfill.deferredGas {
		// The slack pays for more gap than a clock can hold.
		return 0
	}
	fillable, _ := bits.Div64(hi, lo, backfill.deferredGas)
	if fillable >= idleGas {
		return 0
	}
	return idleGas - fillable
}

// newlyStrandedGas estimates how much more of a worker's idle clock gas is
// stranded once the candidate's execution task is placed at startGas, a
// position that findGap returned for it, than is stranded now. backfill is the
// ratio that strandedGas goes by.
//
// Placed above every task, the candidate opens a gap from the worker's last
// task up to startGas, and the gas limit has to stay above its own
// reservation. Placed into a gap, it takes its clock gas out of the gap, and
// its deferred gas raises the reservation of every task after it.
func (b *crossBlockState) newlyStrandedGas(worker int, startGas uint64, req execRequest, queueGasLimit uint64, backfill deferredRatio) uint64 {
	q := &b.queues[worker]
	limit := max(b.blockGasLimit, queueGasLimit)
	slack := func(reserved uint64) uint64 {
		if reserved >= limit {
			return 0
		}
		return limit - reserved
	}
	idleGas, reserved := q.idleGas(), q.reservedTo()
	before := strandedGas(idleGas, slack(reserved), backfill)

	at := sort.Search(len(q.tasks), func(i int) bool {
		return q.tasks[i].startGas >= startGas
	})
	if at == len(q.tasks) {
		idleGas += startGas - q.maxEnd()
		reserved = max(reserved, startGas+req.txGasLimit+q.deferredGas)
	} else {
		next := &q.tasks[at]
		idleGas -= req.clockGas
		reserved = max(reserved, startGas+req.txGasLimit+next.deferredBefore, next.reservedFrom+req.deferredGas)
	}
	after := strandedGas(idleGas, slack(reserved), backfill)
	if after <= before {
		return 0
	}
	return after - before
}

// endOfTaskFrom returns the end of the first task on the queue that starts at
// or above startGas: where a gap search resumes to look past the gap that
// startGas is in. It reports false if there is no such task, that is, if
// startGas is above every task.
func (q *crossQueueState) endOfTaskFrom(startGas uint64) (uint64, bool) {
	at := sort.Search(len(q.tasks), func(i int) bool {
		return q.tasks[i].startGas >= startGas
	})
	if at == len(q.tasks) {
		return 0, false
	}
	return q.tasks[at].endGas, true
}

// findValGap is the validation-side analogue of findGap: it walks a worker's
// gap list and, at each candidate startGas, runs resolveValCollisions against
// the block's placed transactions to honour the prebuilt-schedule executor's
// Rule 3 runtime hazards, advancing to the next gap if a collision bump
// exceeds the current gap.
//
// A validation task has no deferred gas and no gas limit of its own, so it
// only must not overlap the next task, as in findGap's (2), and of the
// conditions that involve the gas limit only (4) applies: where the task
// becomes the queue's last, it may end no higher than the queue gas limit less
// the queue's deferred gas.
// pendingDeferredGas is the deferred gas of a task that is about to be placed
// on this worker but is not on its queue yet: the candidate's own execution
// task, when the search is on the worker that will host it.
func (b *crossBlockState) findValGap(placed []PackedTx, worker int, lo, queueGasLimit, pendingDeferredGas uint64) (uint64, uint64, bool) {
	q := &b.queues[worker]
	tasks := q.tasks
	deferredGas := q.deferredGas + pendingDeferredGas
	if deferredGas > queueGasLimit {
		return 0, 0, false
	}
	queueGasLimit -= deferredGas
	if validationGasPerTx > queueGasLimit {
		return 0, 0, false
	}
	i := sort.Search(len(tasks), func(j int) bool {
		return tasks[j].endGas > lo
	})
	var prevEnd uint64
	if i > 0 {
		prevEnd = tasks[i-1].endGas
	}
	proposed := lo
	if prevEnd > proposed {
		proposed = prevEnd
	}
	for {
		nextStart := queueGasLimit
		if i < len(tasks) {
			nextStart = tasks[i].startGas
		}
		for proposed+validationGasPerTx <= nextStart {
			bumped := resolveValCollisions(placed, proposed, q.workerID)
			if bumped == proposed {
				return proposed, proposed - prevEnd, true
			}
			proposed = bumped
		}
		if i >= len(tasks) {
			return 0, 0, false
		}
		prevEnd = tasks[i].endGas
		proposed = prevEnd
		i++
	}
}

// rankBetter returns true when (gap, startGas, workerID) ranks strictly better
// (= lexicographically less) than the current best.
func rankBetter(gap, startGas uint64, workerID int, bestGap, bestStart uint64, bestWorkerID int) bool {
	if gap != bestGap {
		return gap < bestGap
	}
	if startGas != bestStart {
		return startGas < bestStart
	}
	return workerID < bestWorkerID
}

// allCrossQueuesFull returns true when every queue is marked unable to host the
// current candidate — the trigger for emitting the current block.
func allCrossQueuesFull(queues []crossQueueState) bool {
	if len(queues) == 0 {
		return false
	}
	for _, q := range queues {
		if !q.isFull {
			return false
		}
	}
	return true
}

// sortSearchPlaced returns the insertion index that keeps placed sorted
// ascending by Validate.StartGas.
func sortSearchPlaced(placed []PackedTx, valStart uint64) int {
	return sort.Search(len(placed), func(i int) bool {
		return placed[i].Validate.StartGas >= valStart
	})
}
