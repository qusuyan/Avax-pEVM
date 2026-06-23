package repack

import (
	"fmt"
	"sort"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
)

// CrossWorkerConflictPolicy implements the placement algorithm from
// `doc/done/cross_worker_conflict_policy_design.md`, with the
// interval-based packing refinement in
// `doc/cross_worker_interval_packing_design.md`.
//
// For every candidate the policy independently chooses a worker for the
// execution task and a (possibly different) worker for the validation task,
// gated by two separate floors:
//
//   - execFloor (gates E.startGas) — R-vs-W conflicts. The candidate's MVCC
//     snapshot must strictly clear every conflicting predecessor's commit
//     version.
//   - validateFloor (gates V.startGas) — W-vs-W and W-vs-R conflicts. The
//     candidate's V must come strictly after every such predecessor's V in
//     the executor's packed (gas, workerID) order.
//
// Each worker's schedule is held as a sorted list of `[startGas, endGas)`
// intervals (`crossQueueState.tasks`), not a single monotone watermark.
// Placement does a gap search that returns the lowest startGas at or above
// the relevant floor where the worst-case reservation fits between
// previously placed intervals. This lets sub-floor ranges remain reusable
// for future non-conflicting candidates — the practical complaint that
// motivated the refinement.
//
// There is no same-queue conflict-append fallback: a candidate that does not
// fit anywhere is deferred to the pending queue (or triggers an emission if
// every queue is marked full).
//
// The policy emits both a PackedBlock and a matching *blockexecutor.Schedule
// so the prebuilt-schedule deterministic executor can run the block under
// the same plan the policy chose.
type CrossWorkerConflictPolicy struct {
	constraints Constraints
	queues      []crossQueueState
	// placed accumulates every transaction the policy has admitted in the
	// current block, kept sorted ascending by Validate.StartGas via
	// sort-insertion. The conflict-floor pass walks it for R-vs-W /
	// W-vs-W / W-vs-R predecessors; resolveValCollisions binary-searches
	// it for Rule 3 hazard detection. PackedBlock.Txs is materialised
	// from this slice at flush time.
	placed []PackedTx
	// currentGasLimit tracks the widened per-worker gas limit that any
	// oversized singleton admitted into the current block forced. Default
	// is constraints.GasLimit until a singleton with tx.Gas() >= that
	// limit is admitted.
	currentGasLimit uint64
	// priorWriteV / priorReadV are the per-access-key conflict-floor index
	// that replaces the former O(P) scan of p.placed in PushCandidate. Each
	// maps an access key to the maximum Validate.StartGas over placed txs that
	// touched that key via the indicated mode:
	//
	//   - priorWriteV[k]: placed txs that WROTE k. Consulted by a candidate's
	//     reads (R-vs-W -> execFloor) and its writes (W-vs-W -> validateFloor).
	//   - priorReadV[k]:  placed txs that READ k. Consulted only by a
	//     candidate's writes (W-vs-R -> validateFloor).
	//
	// The stored value is the raw validation start; the +2 conflict lift is
	// applied at lookup, exactly as the old per-prior scan did. Both maps are
	// rebuilt per block in resetCurrent.
	priorWriteV map[string]uint64
	priorReadV  map[string]uint64
	// priorCommWriteV indexes commutative balance-delta writes separately so a
	// candidate's own delta writes do not gate on prior deltas (they commute).
	priorCommWriteV map[string]uint64
}

func (CrossWorkerConflictPolicy) Name() string { return "cross_worker_conflict" }

// validationGasPerTx is the per-tx scheduler gas charged to validation. Under
// the no-re-execution and zero-commit-gas assumptions documented in
// `doc/done/cross_worker_conflict_policy_design.md`, every validation task on
// every worker advances worker top-level gas by exactly this much (the `+1`
// boundary bump after commitTx, with EstimateCommitGas() == 0).
const validationGasPerTx uint64 = 1

// queueEntry is one placed task footprint on a worker, expressed as a
// half-open interval `[startGas, endGas)`. The interval is what the executor
// will consume at runtime; gaps between adjacent entries are slack the
// executor's Rule 1 advances through silently.
//
// endGas reflects the *committed* footprint (txGasUsed for E, +1 for V); the
// worst-case-vs-actual hazard is the same one the scalar-watermark variant
// of this policy already lived with — runtime Rule 1 surfaces a real
// overrun.
type queueEntry struct {
	startGas uint64
	endGas   uint64
}

// crossQueueState is the per-worker schedule. tasks is sorted ascending by
// startGas with no overlapping entries. isFull marks a queue that cannot
// host the current candidate's worst-case reservation at or above its
// applicable floor; when every queue is marked full the policy emits the
// current block so subsequent candidates can retry against fresh queues.
type crossQueueState struct {
	workerID int
	tasks    []queueEntry
	isFull   bool
}

// maxEnd is the highest endGas across the queue's tasks (zero for an empty
// queue). It plays the same role as the legacy `gasUsed` watermark in the
// mark-full guard "queue's own clock hasn't reached the floor yet".
func (q *crossQueueState) maxEnd() uint64 {
	if len(q.tasks) == 0 {
		return 0
	}
	return q.tasks[len(q.tasks)-1].endGas
}

func NewCrossWorkerConflictPolicy(constraints Constraints) (*CrossWorkerConflictPolicy, error) {
	constraints, err := NormalizeConstraints(constraints)
	if err != nil {
		return nil, err
	}
	if constraints.Workers <= 0 {
		return nil, fmt.Errorf("workers must be positive")
	}
	p := &CrossWorkerConflictPolicy{constraints: constraints}
	p.resetCurrent()
	return p, nil
}

func (p *CrossWorkerConflictPolicy) PushCandidate(candidate Candidate) (PushResult, error) {
	if candidate.Tx == nil {
		return PushResult{}, fmt.Errorf("nil tx at sequence %d", candidate.Sequence)
	}
	txGasLimit := candidate.Tx.Gas()
	txGasUsed := candidate.Metadata.EffectiveGas(txGasLimit)

	// Floors from previously placed transactions, read from the per-key
	// conflict-floor index instead of scanning every placed tx. Per-key (not
	// per-queue) gating ensures unrelated writes never over-gate a candidate.
	//
	//   - R-vs-W (execFloor): candidate reads a key a prior wrote. The +2 lift
	//     (= prior.V.endGas + 1) clears the predecessor's commit version
	//     `(V.endGas, txIndex+1)` regardless of worker IDs (see
	//     statedb_mvcc_block_state.go's strict `newestBefore` and the commit's
	//     `txIndex+1` lower bits).
	//   - W-vs-W / W-vs-R (validateFloor): candidate writes a key a prior wrote
	//     or read. The same +2 gives the +1 of Rule 3 slack so the executor's
	//     `V(i-1).commitCompletionPos <= V(i).Pos` holds across all V pairs.
	var execFloor, validateFloor uint64
	for k := range candidate.Metadata.ReadSet {
		// RAW: reader depends on the latest writer of the key (absolute or delta).
		if v, ok := p.priorWriteV[k]; ok && v+2 > execFloor {
			execFloor = v + 2
		}
		if v, ok := p.priorCommWriteV[k]; ok && v+2 > execFloor {
			execFloor = v + 2
		}
	}
	for k := range candidate.Metadata.WriteSet {
		if v, ok := p.priorWriteV[k]; ok && v+2 > validateFloor {
			validateFloor = v + 2
		}
		if v, ok := p.priorCommWriteV[k]; ok && v+2 > validateFloor {
			validateFloor = v + 2
		}
		if v, ok := p.priorReadV[k]; ok && v+2 > validateFloor {
			validateFloor = v + 2
		}
	}
	// Commutative balance-delta writes conflict with prior absolute writes and
	// prior reads, but not with other deltas (mergeBalanceWrites commutes them).
	for k := range candidate.Metadata.CommWriteSet {
		if v, ok := p.priorWriteV[k]; ok && v+2 > validateFloor {
			validateFloor = v + 2
		}
		if v, ok := p.priorReadV[k]; ok && v+2 > validateFloor {
			validateFloor = v + 2
		}
	}

	// Mirror SequentialFillPolicy/ConflictAwarePolicy: widen the per-worker gas
	// limit for oversized singletons so they can land on an empty queue instead of
	// looping in pending replay. The budget must cover BOTH the execution task
	// (worst-case reservation txGasLimit) AND the validation task, which is placed
	// at eEnd+1 (the validateFloor) and spans validationGasPerTx. Reserving only
	// txGasLimit+validationGasPerTx (the old value) left no slot for V above an
	// execution that ends near txGasLimit, so chooseValWorker failed on every
	// worker and the candidate looped in pending forever. This stays in lockstep
	// with builder.go's block-level header.GasLimit widening, which reserves the
	// same per-worker headroom (tx.Gas()+1+validationGasPerTx) against tx.Gas().
	queueGasLimit := p.constraints.GasLimit
	if minSingletonGas := txGasLimit + 1 + validationGasPerTx; queueGasLimit < minSingletonGas {
		queueGasLimit = minSingletonGas
	}

	// Step 1: choose the execution worker. findGap enforces both fit
	// invariants separately: txGasLimit against queueGasLimit, txGasUsed
	// against the next placed task's startGas. See findGap's doc.
	eWorker, eStart := p.chooseExecWorker(execFloor, txGasLimit, txGasUsed, queueGasLimit)
	if eWorker < 0 {
		return p.handleNoFit(candidate, execFloor, txGasLimit, txGasUsed, queueGasLimit)
	}
	eEnd := eStart + txGasUsed

	// Step 2: choose the validation worker. Fold `eEnd + 1` into the V floor
	// so the worker selection doesn't need a separate cross-vs-same-worker
	// branch. The +1 covers two cases at once:
	//   - same worker: V.startGas >= eEnd + 1 leaves a 1-gas idle gap, which
	//     the executor's Rule 1 advances through silently.
	//   - cross worker: V.startGas > eEnd in the gas field, so V.Pos strictly
	//     clears E.execCompletionPos under packed (gas, workerID) order
	//     regardless of which worker IDs are involved.
	//
	// Because validateFloor > eEnd, V's findGap on the eWorker queue starts
	// strictly past the E interval — so we do NOT need to tentatively
	// insert E for V's gap search to be correct. We insert both reservations
	// only after V is known to fit; a V failure leaves queue state untouched.
	if eEnd+1 > validateFloor {
		validateFloor = eEnd + 1
	}
	vWorker, vStart := p.chooseValWorker(validateFloor, queueGasLimit)
	if vWorker < 0 {
		return p.handleNoFit(candidate, execFloor, txGasLimit, txGasUsed, queueGasLimit)
	}
	vEnd := vStart + validationGasPerTx
	p.queues[eWorker].insertTask(eStart, eEnd)
	p.queues[vWorker].insertTask(vStart, vEnd)

	packed := PackedTx{
		Candidate: candidate,
		Execute: Placement{
			WorkerID: eWorker,
			StartGas: eStart,
			EndGas:   eEnd,
		},
		Validate: Placement{
			WorkerID: vWorker,
			StartGas: vStart,
			EndGas:   vEnd,
		},
	}
	p.insertPlaced(packed)
	p.indexPlaced(candidate.Metadata, vStart)
	if queueGasLimit > p.currentGasLimit {
		p.currentGasLimit = queueGasLimit
	}
	return PushResult{CandidateIncluded: true}, nil
}

// chooseExecWorker picks the worker that wastes the least gas to satisfy the
// execution floor. Ranking is:
//
//  1. smallest gap (`startGas - prev.endGas`) — workers where the candidate
//     drops in flush with an existing interval (gap 0) are preferred over
//     workers that would idle up to the floor.
//  2. smallest startGas — tighter overall schedule.
//  3. smallest worker ID — deterministic tiebreak.
//
// The fit check carries both gas values down into findGap: txGasLimit
// pins the consensus-side worst-case footprint against the queue's gas
// budget, while txGasUsed pins the scheduler-clock footprint that
// insertTask will install against the next placed task. See findGap for
// the full invariants.
func (p *CrossWorkerConflictPolicy) chooseExecWorker(execFloor, txGasLimit, txGasUsed, queueGasLimit uint64) (int, uint64) {
	best := -1
	var bestStart, bestGap uint64
	for i := range p.queues {
		q := &p.queues[i]
		startGas, gap, ok := findGap(q.tasks, execFloor, txGasLimit, txGasUsed, queueGasLimit)
		if !ok {
			continue
		}
		if best == -1 || rankBetter(gap, startGas, q.workerID, bestGap, bestStart, p.queues[best].workerID) {
			best = i
			bestStart = startGas
			bestGap = gap
		}
	}
	return best, bestStart
}

// chooseValWorker picks the worker that wastes the least gas to schedule V,
// using the same `(gap, startGas, workerID)` ranking as chooseExecWorker.
// The candidate's V floor includes:
//
//   - the worker's own gap layout
//   - validateFloor (already folded by the caller: W-vs-W / W-vs-R gating
//     against prior Vs, plus eEnd + 1 so V always clears E's
//     execCompletionPos under the packed total order regardless of worker IDs)
//   - Rule 3 collision bumps (folded into findValGap), which advance the
//     proposed start past any prior V whose position would otherwise fail
//     the executor's Rule 3 runtime check
//
// Returns workerID = -1 when no worker can host the V reservation, mirroring
// chooseExecWorker.
func (p *CrossWorkerConflictPolicy) chooseValWorker(validateFloor, queueGasLimit uint64) (int, uint64) {
	best := -1
	var bestStart, bestGap uint64
	for i := range p.queues {
		q := &p.queues[i]
		start, gap, ok := p.findValGap(q.tasks, validateFloor, queueGasLimit, q.workerID)
		if !ok {
			continue
		}
		if best == -1 || rankBetter(gap, start, q.workerID, bestGap, bestStart, p.queues[best].workerID) {
			best = i
			bestStart = start
			bestGap = gap
		}
	}
	return best, bestStart
}

// findGap finds the lowest `startGas` at or above `lo` such that the
// candidate's placement on this worker satisfies BOTH of the following
// invariants:
//
//	(1) startGas + txGasLimit <= queueGasLimit
//	(2) startGas + txGasUsed  <= nextStart
//
// where `nextStart` is the startGas of the immediately-following task on
// this worker (or queueGasLimit if none).
//
// Invariant (1) is the per-worker consensus-gas budget check: it pins the
// worst-case footprint that the executor might actually consume against
// the queue's gas limit (which builder.go keeps in lockstep with the
// block-level header.GasLimit). Invariant (2) is the actual scheduling
// constraint: the slot we will insertTask is [startGas, startGas+txGasUsed),
// and that interval must not overlap the next placed task. Splitting the
// check lets a stipend-inflated tx (txGasUsed > txGasLimit) fit a gap
// whose room can accept the inserted footprint even when the historical
// worst-case-vs-nextStart check (max(txGasLimit, txGasUsed) <= nextStart)
// would have falsely refused it.
//
// Returns the chosen `startGas`, the idle gap on the worker `startGas -
// prevEnd` (where prevEnd is the end of the immediately preceding task,
// or 0 if none), and a fit flag.
//
// The walk is monotone in i (the cursor over `tasks`): each iteration
// either accepts the current gap or advances past the current task. Worst
// case it inspects every task; with a binary-search start the typical
// "append at the tail" case is O(log K).
func findGap(tasks []queueEntry, lo, txGasLimit, txGasUsed, queueGasLimit uint64) (uint64, uint64, bool) {
	if txGasLimit > queueGasLimit {
		// Worst-case footprint cannot fit in the queue's gas budget at any
		// position; no walk can help.
		return 0, 0, false
	}
	// Binary search for the first task whose endGas > lo. Anything before
	// that index ends at or below lo and therefore cannot constrain a
	// reservation starting at lo or above.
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
		// Invariant (1): once the worst-case end overshoots queueGasLimit,
		// no later gap on this worker can satisfy it either (proposed only
		// grows along the walk).
		if proposed+txGasLimit > queueGasLimit {
			return 0, 0, false
		}
		nextStart := queueGasLimit
		if i < len(tasks) {
			nextStart = tasks[i].startGas
		}
		// Invariant (2): the inserted footprint must not overlap the next
		// task (or run past queueGasLimit at the tail).
		if proposed+txGasUsed <= nextStart {
			return proposed, proposed - prevEnd, true
		}
		if i >= len(tasks) {
			// We are at the tail and even the inserted footprint does not
			// fit; no further advancement is possible.
			return 0, 0, false
		}
		prevEnd = tasks[i].endGas
		proposed = prevEnd
		i++
	}
}

// findValGap is the validation-side analogue of findGap. In addition to
// the gap-overlap walk, each candidate `startGas` is run through
// resolveValCollisions to honour the executor's Rule 3 runtime hazards.
// If the collision resolver bumps the start past the current gap's upper
// edge, the walk advances to the next gap rather than restarting the
// whole search from chooseValWorker. The size is fixed at
// `validationGasPerTx` since V's reservation is always a 1-gas slot.
//
// resolveValCollisions only ever bumps upward (by +1 or +2), so the inner
// bump loop terminates in O(gap-width) and the outer task walk is O(K).
func (p *CrossWorkerConflictPolicy) findValGap(tasks []queueEntry, lo, queueGasLimit uint64, workerID int) (uint64, uint64, bool) {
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
		// Try positions within the current gap, advancing `proposed` past
		// each Rule 3 collision until either a stable position is found or
		// the bump exceeds the gap's upper edge.
		for proposed+validationGasPerTx <= nextStart {
			bumped := resolveValCollisions(p.placed, proposed, workerID)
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

// insertTask inserts a `[startGas, endGas)` interval into a queue's sorted
// task list. Non-overlap with neighbours is enforced via an assertion (the
// callers — chooseExecWorker / chooseValWorker — only invoke this after a
// findGap success, which guarantees non-overlap).
func (q *crossQueueState) insertTask(startGas, endGas uint64) {
	entry := queueEntry{startGas: startGas, endGas: endGas}
	at := sort.Search(len(q.tasks), func(i int) bool {
		return q.tasks[i].startGas >= startGas
	})
	// Sanity guards. Misuse should never happen: findGap returned a slot
	// that does not overlap any neighbour, so both checks must pass.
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

// indexPlaced folds a freshly placed tx's accesses into the conflict-floor
// index, keyed on its validation start position. Called once per successful
// placement (mirroring insertPlaced) so the index reflects exactly the set of
// placed txs the old per-prior scan walked. Each key retains the maximum
// validation start across all placed txs that touched it in the given mode.
func (p *CrossWorkerConflictPolicy) indexPlaced(meta TxMetadata, valStart uint64) {
	for k := range meta.WriteSet {
		if cur, ok := p.priorWriteV[k]; !ok || valStart > cur {
			p.priorWriteV[k] = valStart
		}
	}
	for k := range meta.CommWriteSet {
		if cur, ok := p.priorCommWriteV[k]; !ok || valStart > cur {
			p.priorCommWriteV[k] = valStart
		}
	}
	for k := range meta.ReadSet {
		if cur, ok := p.priorReadV[k]; !ok || valStart > cur {
			p.priorReadV[k] = valStart
		}
	}
}

// rankBetter compares two worker placements under the (gap, startGas, workerID)
// total order. It returns true when (gap, startGas, workerID) ranks strictly
// better (= lexicographically less) than the current best.
func rankBetter(gap, startGas uint64, workerID int, bestGap, bestStart uint64, bestWorkerID int) bool {
	if gap != bestGap {
		return gap < bestGap
	}
	if startGas != bestStart {
		return startGas < bestStart
	}
	return workerID < bestWorkerID
}

// insertPlaced inserts a PackedTx into p.placed while keeping the slice
// sorted ascending by Validate.StartGas. The sorted invariant is what lets
// resolveValCollisions use binary search + a single forward walk.
// resolveValCollisions guarantees each new V.startGas is unique among priors
// (case 1 in the bump rules would otherwise have lifted it past the prior),
// so sort.Search returns a single well-defined insertion point.
func (p *CrossWorkerConflictPolicy) insertPlaced(packed PackedTx) {
	at := sort.Search(len(p.placed), func(i int) bool {
		return p.placed[i].Validate.StartGas >= packed.Validate.StartGas
	})
	p.placed = append(p.placed, PackedTx{})
	copy(p.placed[at+1:], p.placed[at:len(p.placed)-1])
	p.placed[at] = packed
}

// resolveValCollisions bumps a proposed V start gas upward until it does not
// collide with any prior V under the prebuilt-schedule executor's Rule 3
// runtime check. It is a package-level helper shared by both policies
// (cross_worker's findValGap and conflict_aware's placement loop), each of
// which retries if a bump pushes the proposal past its available room.
//
// The check requires that for every pair of V positions in the block, the
// earlier-in-sort V's commit completion position (= V.startGas + 1 in the
// gas field, with the same workerID) does not exceed the later V's scheduled
// position under packed `(gas, workerID)` order. Three concrete hazards must
// be avoided:
//
//   - same V.startGas across workers: whichever sorts earlier (lower
//     workerID) commits at gas+1, exceeding the other's Pos.
//   - candidate higher in sort, gap-1 from prior, candidate.workerID < prior.workerID:
//     prior.commit at (prior.V.startGas+1, prior.workerID) exceeds candidate.V.Pos.
//   - candidate lower in sort, gap-1 from prior, candidate.workerID > prior.workerID:
//     candidate.commit at (candidate.V.startGas+1, candidate.workerID) exceeds prior.V.Pos.
//
// Implementation: placed is kept sorted ascending by Validate.StartGas,
// so a binary search lands on the first prior that could possibly collide
// (`Validate.StartGas >= proposed - 1`) and a single forward walk handles all
// bumps. Each iteration either leaves `proposed` unchanged or bumps it
// upward; the loop exits as soon as a prior is more than 1 above proposed
// (its commit at `+1` cannot reach the candidate).
func resolveValCollisions(placed []PackedTx, proposed uint64, workerID int) uint64 {
	lowerBound := proposed
	if proposed > 0 {
		lowerBound = proposed - 1
	}
	i := sort.Search(len(placed), func(i int) bool {
		return placed[i].Validate.StartGas >= lowerBound
	})
	for ; i < len(placed); i++ {
		prior := &placed[i].Validate
		if prior.StartGas > proposed+1 {
			break
		}
		switch {
		case prior.StartGas == proposed:
			proposed = prior.StartGas + 2
		case prior.StartGas+1 == proposed && workerID < prior.WorkerID:
			proposed = prior.StartGas + 2
		case prior.StartGas == proposed+1 && workerID > prior.WorkerID:
			proposed = prior.StartGas + 1
		}
	}
	return proposed
}

// handleNoFit is the shared path for "no worker accepted either E or V". It
// marks queues that are *naturally* exhausted (their own gas progression has
// run past any reasonable floor and can't fit another worst-case E), then
// either emits the current block (if every queue is now marked full) or
// defers the candidate to pending.
func (p *CrossWorkerConflictPolicy) handleNoFit(
	candidate Candidate,
	execFloor, txGasLimit, txGasUsed, queueGasLimit uint64,
) (PushResult, error) {
	p.markFullForCandidate(execFloor, txGasLimit, txGasUsed, queueGasLimit)
	if allCrossQueuesFull(p.queues) {
		if len(p.placed) == 0 {
			return PushResult{}, fmt.Errorf("candidate at sequence %d does not fit on any worker (execFloor=%d, queueGasLimit=%d)", candidate.Sequence, execFloor, queueGasLimit)
		}
		block, schedule := p.flush()
		return PushResult{
			EmittedBlock:    block,
			EmittedSchedule: schedule,
		}, nil
	}
	return PushResult{CandidateIncluded: false}, nil
}

// markFullForCandidate marks a queue exhausted only when no gap *anywhere*
// in the queue can host the current candidate's worst-case E reservation.
// Two distinct sources of slack are preserved:
//
//   - Queues whose own clock hasn't reached execFloor yet (the fast path
//     below). The whole [0, queueGasLimit) range is open for future
//     candidates with a lower floor, regardless of the current candidate's
//     size.
//   - Queues whose clock has reached execFloor but still have usable gaps
//     *below* the floor between previously placed tasks. The current
//     candidate cannot use those gaps (its execFloor pins it higher), but
//     a future non-conflicting candidate with a lower floor can — so the
//     queue is not marked full unless no gap of size txGasLimit exists
//     anywhere.
//
// V's worst-case end gas (+1) is dominated by E's worst-case end gas in
// every realistic configuration, so only the E side is checked here.
func (p *CrossWorkerConflictPolicy) markFullForCandidate(execFloor, txGasLimit, txGasUsed, queueGasLimit uint64) {
	for i := range p.queues {
		q := &p.queues[i]
		if q.maxEnd() < execFloor {
			// Queue's own clock hasn't reached the floor yet: a future
			// non-conflicting candidate with no floor can still use this
			// queue's range.
			continue
		}
		// Search from gas 0, not from execFloor. Sub-floor gaps are
		// invisible to the current candidate but remain available for
		// future candidates with a lower conflict floor. Both invariants
		// must hold; see findGap.
		if _, _, ok := findGap(q.tasks, 0, txGasLimit, txGasUsed, queueGasLimit); !ok {
			q.isFull = true
		}
	}
}

// ForceEmitCurrent returns the current (PackedBlock, Schedule) pair, sorted
// by validation start position under the packed (gas, workerID) total order.
// The packed block is empty (nil) when no candidates have been placed.
func (p *CrossWorkerConflictPolicy) ForceEmitCurrent() (*PackedBlock, *blockexecutor.Schedule, error) {
	if len(p.placed) == 0 {
		return nil, nil, nil
	}
	block, schedule := p.flush()
	return block, schedule, nil
}

// flush materialises the emitted PackedBlock from p.placed, computes the
// per-worker QueueGasUsed summary, builds the matching schedule, resets the
// policy's per-block state, and returns the pair.
func (p *CrossWorkerConflictPolicy) flush() (*PackedBlock, *blockexecutor.Schedule) {
	gasLimit := p.constraints.GasLimit
	if p.currentGasLimit > gasLimit {
		gasLimit = p.currentGasLimit
	}
	block := PackedBlock{
		GasLimit:     gasLimit,
		Txs:          make([]PackedTx, len(p.placed)),
		QueueGasUsed: make([]uint64, p.constraints.Workers),
	}
	copy(block.Txs, p.placed)
	// p.placed is already sorted ascending by Validate.StartGas via
	// insertPlaced. SortByValidatePosition is stable and applies the full
	// (StartGas, WorkerID, Sequence) tiebreak just in case the unique-V
	// invariant ever weakens.
	block.SortByValidatePosition()
	for w := range p.queues {
		block.QueueGasUsed[w] = p.queues[w].maxEnd()
	}
	schedule := scheduleFromBlock(&block)
	p.resetCurrent()
	return &block, schedule
}

func scheduleFromBlock(block *PackedBlock) *blockexecutor.Schedule {
	tasks := make([]blockexecutor.TxPlacement, len(block.Txs))
	for i, tx := range block.Txs {
		tasks[i] = blockexecutor.TxPlacement{
			Execute: blockexecutor.TaskSlot{
				Gas:      tx.Execute.StartGas,
				WorkerID: tx.Execute.WorkerID,
			},
			Validate: blockexecutor.TaskSlot{
				Gas:      tx.Validate.StartGas,
				WorkerID: tx.Validate.WorkerID,
			},
		}
	}
	return &blockexecutor.Schedule{Txs: tasks}
}

func (p *CrossWorkerConflictPolicy) resetCurrent() {
	p.queues = make([]crossQueueState, p.constraints.Workers)
	for i := range p.queues {
		p.queues[i] = crossQueueState{workerID: i}
	}
	// Clear the slice contents before truncating: p.placed[:0] keeps the
	// backing array, whose tail slots would otherwise pin the just-emitted
	// block's Candidates (txState -> blockState, receipt) until overwritten.
	clear(p.placed)
	p.placed = p.placed[:0]
	p.priorWriteV = make(map[string]uint64)
	p.priorReadV = make(map[string]uint64)
	p.priorCommWriteV = make(map[string]uint64)
	p.currentGasLimit = p.constraints.GasLimit
}

func (p *CrossWorkerConflictPolicy) GasLimit() uint64 {
	return p.constraints.GasLimit
}

func (p *CrossWorkerConflictPolicy) NumWorkers() uint64 {
	return p.constraints.Workers
}

// allCrossQueuesFull returns true when every queue is marked unable to host
// the current candidate (no gap can fit the candidate's worst-case E at or
// above its execFloor). This is the trigger for emitting the current block
// so the candidate can retry against fresh queue state.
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
