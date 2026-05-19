package repack

import (
	"fmt"
	"sort"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
)

// CrossWorkerConflictPolicy implements the placement algorithm from
// `doc/cross_worker_conflict_policy_design.md`. For every candidate it
// independently chooses a worker for the execution task and a (possibly
// different) worker for the validation task, gated by two separate floors:
//
//   - execFloor (gates E.startGas) — R-vs-W conflicts. The candidate's MVCC
//     snapshot must strictly clear every conflicting predecessor's commit
//     version.
//   - validateFloor (gates V.startGas) — W-vs-W and W-vs-R conflicts. The
//     candidate's V must come strictly after every such predecessor's V in
//     the executor's packed (gas, workerID) order.
//
// Separating the E and V worker decisions lets V move to a less-loaded worker
// when its floor would otherwise leave a wide idle gap on E's worker. The
// executor's Rule 1 silently advances each worker through any idle gas, so
// the schedule's E.endGas and V.startGas don't need to be adjacent.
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
	// current.Txs is maintained sorted ascending by Validate.StartGas via
	// sort-insertion in PushCandidate. The sorted invariant feeds two uses:
	//   - the conflict floor loop iterates current.Txs to find every
	//     R-vs-W / W-vs-W / W-vs-R predecessor (order doesn't matter for
	//     this pass)
	//   - resolveValCollisions binary-searches into current.Txs to find the
	//     local validateStart neighborhood for Rule 3 collision checks
	current PackedBlock
	queues  []crossQueueState
}

func (CrossWorkerConflictPolicy) Name() string { return "cross_worker_conflict" }

// validationGasPerTx is the per-tx scheduler gas charged to validation. Under
// the no-re-execution and zero-commit-gas assumptions documented in
// `doc/cross_worker_conflict_policy_design.md`, every validation task on every
// worker advances worker top-level gas by exactly this much (the `+1`
// boundary bump after commitTx, with EstimateCommitGas() == 0).
const validationGasPerTx uint64 = 1

// crossQueueState holds the per-worker scheduling clock. gasUsed is the worker's
// next available scheduled gas (the end of the latest task placed on it,
// whether E or V). With E and V scheduled independently, a single worker's
// queue interleaves both kinds of tasks in scheduled-gas order. isFull marks
// a queue that cannot host the current candidate (because either its E or V
// would overflow the per-worker gas limit); when every queue is marked the
// policy emits the current block.
type crossQueueState struct {
	workerID int
	gasUsed  uint64
	isFull   bool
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

	// Floors from previously placed transactions. Walk per-tx records (not
	// per-queue unions) so unrelated writes never over-gate a candidate.
	var execFloor, validateFloor uint64
	for i := range p.current.Txs {
		prior := &p.current.Txs[i]
		priorMeta := prior.Candidate.Metadata
		priorValStart := prior.Validate.StartGas
		if Overlaps(candidate.Metadata.ReadSet, priorMeta.WriteSet) {
			// R-vs-W: candidate.E.startGas > prior.V.endGas under packed
			// order. The +2 lift (= prior.V.endGas + 1) clears the
			// predecessor's commit version `(V.endGas, txIndex+1)` regardless
			// of worker IDs (see statedb_mvcc_block_state.go's strict
			// `newestBefore` and the commit's `txIndex+1` lower bits).
			floor := priorValStart + 2
			if floor > execFloor {
				execFloor = floor
			}
		}
		if Overlaps(candidate.Metadata.WriteSet, priorMeta.WriteSet) ||
			Overlaps(candidate.Metadata.WriteSet, priorMeta.ReadSet) {
			// W-vs-W or W-vs-R: candidate.V.startGas > prior.V.startGas under
			// packed order, with an additional +1 of slack so the executor's
			// Rule 3 runtime check `V(i-1).commitCompletionPos <= V(i).Pos`
			// holds across all V pairs.
			floor := priorValStart + 2
			if floor > validateFloor {
				validateFloor = floor
			}
		}
	}

	// Mirror SequentialFillPolicy/ConflictAwarePolicy: widen the per-worker
	// gas limit for oversized singletons so they can land on an empty queue
	// instead of looping in pending replay.
	queueGasLimit := p.constraints.GasLimit
	if queueGasLimit < txGasLimit+validationGasPerTx {
		queueGasLimit = txGasLimit + validationGasPerTx
	}

	// Step 1: choose the execution worker.
	eWorker, eStart := p.chooseExecWorker(execFloor, txGasLimit, queueGasLimit)
	if eWorker < 0 {
		return p.handleNoFit(candidate, execFloor, txGasLimit, queueGasLimit)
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
	if eEnd+1 > validateFloor {
		validateFloor = eEnd + 1
	}
	vWorker, vStart := p.chooseValWorker(validateFloor, queueGasLimit)
	if vWorker < 0 {
		return p.handleNoFit(candidate, execFloor, txGasLimit, queueGasLimit)
	}
	vEnd := vStart + validationGasPerTx

	// Commit both placements. When E and V land on the same worker, the V
	// assignment overwrites the E assignment — that is correct because V was
	// scheduled strictly after E in gas, so vEnd >= eEnd.
	p.queues[eWorker].gasUsed = eEnd
	p.queues[vWorker].gasUsed = vEnd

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
	p.insertPacked(packed)
	p.current.QueueGasUsed[eWorker] = p.queues[eWorker].gasUsed
	if vWorker != eWorker {
		p.current.QueueGasUsed[vWorker] = p.queues[vWorker].gasUsed
	}
	if queueGasLimit > p.current.GasLimit {
		p.current.GasLimit = queueGasLimit
	}
	return PushResult{CandidateIncluded: true}, nil
}

// chooseExecWorker picks the worker that wastes the least gas to satisfy the
// execution floor. Ranking is:
//
//  1. smallest gap (`startGas - q.gasUsed`) — workers already at or above
//     execFloor have gap 0, so they're preferred over workers that would idle
//     up to the floor. Among workers below the floor, the most loaded (closest
//     to the floor) is preferred so as little of the worker's gas range is
//     wasted as possible — that wasted range can never be filled, since
//     subsequent placements on the worker must start at >= q.gasUsed.
//  2. smallest startGas — tighter overall schedule.
//  3. smallest worker ID — deterministic tiebreak.
//
// The check reserves only the E task's worst-case gas; V's reservation is
// handled separately in chooseValWorker.
func (p *CrossWorkerConflictPolicy) chooseExecWorker(execFloor, txGasLimit, queueGasLimit uint64) (int, uint64) {
	best := -1
	var bestStart, bestGap uint64
	for i := range p.queues {
		q := &p.queues[i]
		startGas := q.gasUsed
		if execFloor > startGas {
			startGas = execFloor
		}
		// Use the consensus gas limit (not the speculative GasUsed) for the
		// worst-case end-gas reservation so a tx that runs longer than its
		// speculative estimate cannot overflow the per-worker budget that the
		// prebuilt-schedule executor enforces via perWorkerGasAdmission.
		if startGas+txGasLimit > queueGasLimit {
			continue
		}
		gap := startGas - q.gasUsed
		if best == -1 || rankBetter(gap, startGas, q.workerID, bestGap, bestStart, p.queues[best].workerID) {
			best = i
			bestStart = startGas
			bestGap = gap
		}
	}
	return best, bestStart
}

// chooseValWorker picks the worker that wastes the least gas to schedule V,
// using the same gap-then-startGas-then-workerID ranking as chooseExecWorker.
// The candidate's V floor is:
//
//   - the worker's own gasUsed
//   - validateFloor (already folded by the caller: W-vs-W / W-vs-R gating
//     against prior Vs, plus eEnd + 1 so V always clears E's
//     execCompletionPos under the packed total order regardless of worker IDs)
//   - resolveValCollisions, which bumps the proposal past any prior V whose
//     position would make the executor's Rule 3 runtime check fail
//
// gap is computed against the FINAL startGas (post-collision), so collision
// bumps count toward the worker's wasted-gas score.
func (p *CrossWorkerConflictPolicy) chooseValWorker(validateFloor, queueGasLimit uint64) (int, uint64) {
	best := -1
	var bestStart, bestGap uint64
	for i := range p.queues {
		q := &p.queues[i]
		startGas := q.gasUsed
		if validateFloor > startGas {
			startGas = validateFloor
		}
		startGas = p.resolveValCollisions(startGas, q.workerID)
		if startGas+validationGasPerTx > queueGasLimit {
			continue
		}
		gap := startGas - q.gasUsed
		if best == -1 || rankBetter(gap, startGas, q.workerID, bestGap, bestStart, p.queues[best].workerID) {
			best = i
			bestStart = startGas
			bestGap = gap
		}
	}
	return best, bestStart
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

// insertPacked inserts a PackedTx into p.current.Txs while keeping the slice
// sorted ascending by Validate.StartGas. The sorted invariant is what lets
// resolveValCollisions use binary search + a single forward walk.
// resolveValCollisions guarantees each new V.startGas is unique among priors
// (case 1 in the bump rules would otherwise have lifted it past the prior),
// so sort.Search returns a single well-defined insertion point.
func (p *CrossWorkerConflictPolicy) insertPacked(packed PackedTx) {
	at := sort.Search(len(p.current.Txs), func(i int) bool {
		return p.current.Txs[i].Validate.StartGas >= packed.Validate.StartGas
	})
	p.current.Txs = append(p.current.Txs, PackedTx{})
	copy(p.current.Txs[at+1:], p.current.Txs[at:len(p.current.Txs)-1])
	p.current.Txs[at] = packed
}

// resolveValCollisions bumps a proposed V start gas upward until it does not
// collide with any prior V under the prebuilt-schedule executor's Rule 3
// runtime check. The check requires that for every pair of V positions in the
// block, the earlier-in-sort V's commit completion position (= V.startGas + 1
// in the gas field, with the same workerID) does not exceed the later V's
// scheduled position under packed `(gas, workerID)` order. Three concrete
// hazards must be avoided:
//
//   - same V.startGas across workers: whichever sorts earlier (lower
//     workerID) commits at gas+1, exceeding the other's Pos.
//   - candidate higher in sort, gap-1 from prior, candidate.workerID < prior.workerID:
//     prior.commit at (prior.V.startGas+1, prior.workerID) exceeds candidate.V.Pos.
//   - candidate lower in sort, gap-1 from prior, candidate.workerID > prior.workerID:
//     candidate.commit at (candidate.V.startGas+1, candidate.workerID) exceeds prior.V.Pos.
//
// Implementation: p.current.Txs is kept sorted ascending by Validate.StartGas,
// so a binary search lands on the first prior that could possibly collide
// (`Validate.StartGas >= proposed - 1`) and a single forward walk handles all
// bumps. Each iteration either leaves `proposed` unchanged or bumps it
// upward; the loop exits as soon as a prior is more than 1 above proposed
// (its commit at `+1` cannot reach the candidate). Total work is O(K) where
// K is the number of priors in the local Validate.StartGas neighborhood.
func (p *CrossWorkerConflictPolicy) resolveValCollisions(proposed uint64, workerID int) uint64 {
	lowerBound := proposed
	if proposed > 0 {
		lowerBound = proposed - 1
	}
	i := sort.Search(len(p.current.Txs), func(i int) bool {
		return p.current.Txs[i].Validate.StartGas >= lowerBound
	})
	for ; i < len(p.current.Txs); i++ {
		prior := &p.current.Txs[i].Validate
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
// marks queues that are *naturally* exhausted (their own gasUsed has run
// past any reasonable floor and can't fit another worst-case E), then either
// emits the current block (if every queue is now marked full) or defers the
// candidate to pending.
func (p *CrossWorkerConflictPolicy) handleNoFit(
	candidate Candidate,
	execFloor, txGasLimit, queueGasLimit uint64,
) (PushResult, error) {
	p.markFullForCandidate(execFloor, txGasLimit, queueGasLimit)
	if allCrossQueuesFull(p.queues) {
		if len(p.current.Txs) == 0 {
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

// markFullForCandidate marks a queue as exhausted only when its own gasUsed
// has progressed past the candidate's execFloor and the queue still cannot
// fit the worst-case E. Queues whose gasUsed is below execFloor are not
// marked, because the high floor is the result of a *specific* conflict with
// this candidate — future non-conflicting candidates with lower or zero
// execFloor can still use the queue's range below the floor. Marking such
// queues full would cause a premature emission that throws away that
// capacity, especially when only one queue has progressed far enough to
// induce the high floor.
//
// V's worst-case end gas (+1) is dominated by E's worst-case end gas in
// every realistic configuration, so only the E side is checked here.
func (p *CrossWorkerConflictPolicy) markFullForCandidate(execFloor, txGasLimit, queueGasLimit uint64) {
	for i := range p.queues {
		q := &p.queues[i]
		if q.gasUsed < execFloor {
			continue
		}
		if q.gasUsed+txGasLimit > queueGasLimit {
			q.isFull = true
		}
	}
}

// ForceEmitCurrent returns the current (PackedBlock, Schedule) pair, sorted
// by validation start position under the packed (gas, workerID) total order.
// The packed block is empty (nil) when no candidates have been placed.
func (p *CrossWorkerConflictPolicy) ForceEmitCurrent() (*PackedBlock, *blockexecutor.Schedule, error) {
	if len(p.current.Txs) == 0 {
		return nil, nil, nil
	}
	block, schedule := p.flush()
	return block, schedule, nil
}

// flush sorts the current block by V position, builds the matching schedule
// (txIndex == position after sort, so txIndex matches V-order = commit order),
// resets the policy's per-block state, and returns both.
func (p *CrossWorkerConflictPolicy) flush() (*PackedBlock, *blockexecutor.Schedule) {
	block := p.current
	block.SortByValidatePosition()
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
	p.current = PackedBlock{
		GasLimit:     p.constraints.GasLimit,
		QueueGasUsed: make([]uint64, p.constraints.Workers),
	}
	p.queues = make([]crossQueueState, p.constraints.Workers)
	for i := range p.queues {
		p.queues[i] = crossQueueState{workerID: i}
	}
}

func (p *CrossWorkerConflictPolicy) GasLimit() uint64 {
	return p.constraints.GasLimit
}

func (p *CrossWorkerConflictPolicy) NumWorkers() uint64 {
	return p.constraints.Workers
}

// allCrossQueuesFull returns true when every queue is marked unable to host
// the current candidate (either its E or V would overflow the per-worker gas
// limit). This is the trigger for emitting the current block so the
// candidate can retry against fresh queue state.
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
