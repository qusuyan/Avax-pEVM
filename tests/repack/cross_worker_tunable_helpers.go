package repack

import (
	"fmt"
	"sort"
)

// This file holds the cross-worker tunable policy's interval-scheduling
// primitives — the per-worker schedule (crossQueueState), the gap searches
// (findGap / findValGapWith), and their small helpers. They are used only by
// CrossWorkerTunablePolicy (and its tests). The validation and schedule
// primitives — validationGasPerTx (which the builder also uses),
// resolveValCollisions, scheduleFromBlock — live in schedule_common.go.

// queueEntry is one placed task footprint on a worker, a half-open interval
// `[startGas, endGas)`. Gaps between adjacent entries are slack the executor's
// Rule 1 advances through silently.
type queueEntry struct {
	startGas uint64
	endGas   uint64
}

// crossQueueState is the per-worker schedule. tasks is sorted ascending by
// startGas with no overlapping entries. isFull marks a queue that could not
// host some no-fit candidate's worst-case reservation at any position since
// the last flush (markFullForCandidate); marks are cleared only by the flush.
// When every queue is marked full the policy emits the current block.
type crossQueueState struct {
	workerID int
	tasks    []queueEntry
	isFull   bool
}

// maxEnd is the highest endGas across the queue's tasks (zero for an empty
// queue) — the queue's clock for the mark-full guard.
func (q *crossQueueState) maxEnd() uint64 {
	if len(q.tasks) == 0 {
		return 0
	}
	return q.tasks[len(q.tasks)-1].endGas
}

// findGap finds the lowest `startGas` at or above `lo` such that the candidate's
// placement satisfies BOTH:
//
//	(1) startGas + txGasLimit <= queueGasLimit       (consensus-gas budget)
//	(2) startGas + txGasUsed  <= nextStart           (no overlap with next task)
//
// where `nextStart` is the startGas of the immediately-following task (or
// queueGasLimit if none). Splitting the checks lets a stipend-inflated tx
// (txGasUsed > txGasLimit) still fit a gap the worst-case-vs-nextStart check
// would have falsely refused. Returns the chosen startGas, the idle gap
// `startGas - prevEnd`, and a fit flag.
func findGap(tasks []queueEntry, lo, txGasLimit, txGasUsed, queueGasLimit uint64) (uint64, uint64, bool) {
	if txGasLimit > queueGasLimit {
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
		if proposed+txGasLimit > queueGasLimit {
			return 0, 0, false
		}
		nextStart := queueGasLimit
		if i < len(tasks) {
			nextStart = tasks[i].startGas
		}
		if proposed+txGasUsed <= nextStart {
			return proposed, proposed - prevEnd, true
		}
		if i >= len(tasks) {
			return 0, 0, false
		}
		prevEnd = tasks[i].endGas
		proposed = prevEnd
		i++
	}
}

// insertTask inserts a `[startGas, endGas)` interval into a queue's sorted task
// list. Non-overlap with neighbours is enforced via an assertion (callers only
// invoke this after a findGap success, which guarantees non-overlap).
func (q *crossQueueState) insertTask(startGas, endGas uint64) {
	entry := queueEntry{startGas: startGas, endGas: endGas}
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

// findValGapWith is the validation-side analogue of findGap: it walks a worker's
// gap list and, at each candidate startGas, runs resolveValCollisions to honour
// the prebuilt-schedule executor's Rule 3 runtime hazards, advancing to the next
// gap if a collision bump exceeds the current gap. It is parameterized on the
// `placed` slice so CrossWorkerTunablePolicy can call it. This is the sole
// implementation (the former CrossWorkerConflictPolicy.findValGap, which it once
// duplicated, was removed when that policy became a tunable config).
func findValGapWith(placed []PackedTx, tasks []queueEntry, lo, queueGasLimit uint64, workerID int) (uint64, uint64, bool) {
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
			bumped := resolveValCollisions(placed, proposed, workerID)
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

// sortSearchPlaced returns the insertion index that keeps placed sorted
// ascending by Validate.StartGas.
func sortSearchPlaced(placed []PackedTx, valStart uint64) int {
	return sort.Search(len(placed), func(i int) bool {
		return placed[i].Validate.StartGas >= valStart
	})
}
