package repack

import (
	"fmt"
	"sort"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/log"
)

// ConflictAwarePolicy implements the queue-based greedy repacking proposal from
// `doc/done/conflict_aware_schedule_design.md`, extended to emit a matching
// *blockexecutor.Schedule so the prebuilt-schedule deterministic executor can
// run the block under the plan the policy chose.
//
// Placement is deliberately simple — this is what distinguishes it from
// CrossWorkerTunablePolicy. Each worker is a single scalar watermark
// (`gasUsed`). For each candidate:
//
//   - pickQueue funnels the candidate onto the busiest queue that already holds
//     a conflicting transaction (any of R-vs-W, W-vs-W, W-vs-R), or the
//     least-loaded queue when nothing conflicts.
//   - The execution task is appended at that queue's watermark (no conflict
//     floor / gap search). Conflicts are ordered purely by co-location: a
//     conflicting successor lands after its predecessor's validation on the
//     same worker, so it serializes naturally.
//   - The validation task sits right after the execution task on the same
//     worker (V.startGas = E.endGas + 1, the 1-gas idle that clears E's
//     execution-completion position).
//
// The only cross-worker adjustment is resolveValCollisions: when an emitted V
// would overlap another worker's V (or start where it ends, with an inverted
// worker ID), the executor's Rule 3 commit-completion check would fail, so V
// is bumped to the next safe slot. This is required for *any* valid
// multi-worker schedule and is independent of the placement strategy.
type ConflictAwarePolicy struct {
	constraints Constraints
	queues      []conflictAwareQueueState
	// placed accumulates every admitted tx in the current block, kept sorted
	// ascending by Validate.StartGas via sort-insertion so resolveValCollisions
	// can binary-search it. flush materialises the block from it.
	placed []PackedTx
	// currentGasLimit tracks the widened per-worker gas limit any oversized
	// singleton admitted into the current block forced.
	currentGasLimit uint64
}

func (ConflictAwarePolicy) Name() string { return "conflict_aware" }

// conflictAwareQueueState is one worker's scalar watermark plus the union of the
// access keys of every transaction placed on it. gasUsed is where the next
// execution task on this worker lands (it has advanced past the last placed V
// plus the 1-gas gap that lets a conflicting successor clear it). writeSet /
// readSet are an O(K) pre-check that lets pickQueue skip the O(P) scan of placed
// when the candidate conflicts with nothing.
//
// gasUsed is a position on the worker's gas clock. deferredGas is the gas that
// the execution tasks placed on the worker consume without advancing its
// clock; the deterministic executors charge it against the worker's gas limit
// (doc/deferred_sstore_worker_gas_design.md). What the worker has used of the
// queue gas limit is the two together: gasLimitUsed.
type conflictAwareQueueState struct {
	workerID     int
	gasUsed      uint64
	deferredGas  uint64
	isFull       bool
	writeSet     AccessSet // non-commutative writes placed on this queue
	readSet      AccessSet
	commWriteSet AccessSet // commutative balance-delta writes placed on this queue
}

// gasLimitUsed is how much of the worker's gas limit is used once its clock has
// reached the watermark.
func (q *conflictAwareQueueState) gasLimitUsed() uint64 {
	return q.gasUsed + q.deferredGas
}

// conflicts reports whether the candidate overlaps the queue's access unions
// under any real conflict direction. Commutative balance-delta writes (commWrite)
// do NOT conflict with each other — only with absolute writes and reads — so two
// txs that merely increment the same balance (e.g. the coinbase reward) are not
// forced onto the same queue.
func (q *conflictAwareQueueState) conflicts(cand Candidate) bool {
	m := cand.Metadata
	return Overlaps(m.ReadSet, q.writeSet) || Overlaps(m.ReadSet, q.commWriteSet) || // R-vs-W (reader depends on any writer)
		Overlaps(m.WriteSet, q.writeSet) || Overlaps(m.WriteSet, q.commWriteSet) || Overlaps(m.WriteSet, q.readSet) || // absolute write vs any write / read
		Overlaps(m.CommWriteSet, q.writeSet) || Overlaps(m.CommWriteSet, q.readSet) // delta write vs absolute write / read (NOT vs delta)
}

func NewConflictAwarePolicy(constraints Constraints) (*ConflictAwarePolicy, error) {
	constraints, err := NormalizeConstraints(constraints)
	if err != nil {
		return nil, err
	}
	if constraints.Workers <= 0 {
		return nil, fmt.Errorf("workers must be positive")
	}
	p := &ConflictAwarePolicy{constraints: constraints}
	p.resetCurrent()
	return p, nil
}

func (p *ConflictAwarePolicy) PushCandidate(candidate Candidate) (PushResult, error) {
	if candidate.Tx == nil {
		return PushResult{}, fmt.Errorf("nil tx at sequence %d", candidate.Sequence)
	}
	txGasLimit := candidate.Tx.Gas()
	// The execution task's footprint on the worker's clock is the gas that
	// advances the clock in the deterministic executors. The gas they defer is
	// reserved against the worker's gas limit instead.
	clockGas := candidate.Metadata.ClockGas(txGasLimit)
	deferredGas := candidate.Metadata.EffectiveDeferredGas()

	// Oversized-singleton widening: reserve room for BOTH the execution task
	// (worst-case reservation txGasLimit) AND the validation task, which sits at
	// eEnd+1 and spans validationGasPerTx. Reserving only txGasLimit+
	// validationGasPerTx left no slot for V above an execution that ends near
	// txGasLimit (vEnd > queueGasLimit below), so such a singleton failed its fit
	// check on every queue and was deferred to pending forever. Stays in lockstep
	// with builder.go's block-level header.GasLimit widening (same headroom).
	queueGasLimit := p.constraints.GasLimit
	if minSingletonGas := txGasLimit + 1 + validationGasPerTx; queueGasLimit < minSingletonGas {
		queueGasLimit = minSingletonGas
	}

	queueIdx, hasConflict, ok := p.pickQueue(candidate)
	if !ok {
		// Non-conflicting candidate, but every queue is marked full.
		return p.emitOrDefer(candidate)
	}
	q := &p.queues[queueIdx]

	// Append E at the queue watermark; V sits right after E (the +1 clears E's
	// execution-completion position on this worker). resolveValCollisions bumps
	// V only if it would clash with another worker's V under Rule 3.
	eStart := q.gasUsed
	eEnd := eStart + clockGas
	vStart := resolveValCollisions(p.placed, eEnd+1, q.workerID)
	vEnd := vStart + validationGasPerTx

	// Fit check, against the worker's gas limit. E's worst-case reservation
	// (txGasLimit) must fit in what the worker has left when E starts, and the
	// installed E+V footprint (vEnd) together with everything deferred on the
	// worker, this candidate's deferred gas included, must fit the gas limit.
	if q.gasLimitUsed()+txGasLimit > queueGasLimit || vEnd+q.deferredGas+deferredGas > queueGasLimit {
		if hasConflict {
			// The candidate must run after its conflicting predecessors, which
			// live on this queue; it cannot be relocated. Mark only this queue
			// full and defer — the other queues stay open for future
			// non-conflicting candidates. (emitOrDefer emits instead of
			// deferring if this was the last open queue.)
			q.isFull = true
		} else {
			// Intuition: a non-conflicting candidate is free to go anywhere, so
			// pickQueue handed it the *least-loaded* non-full queue — and it
			// still didn't fit. Every other non-full queue is at least as
			// loaded, so none of them can host it either: this candidate fits
			// nowhere in the current block. Mark all such queues full so
			// emitOrDefer sees an all-full block and emits it now, rather than
			// deferring a candidate that can never fit on retry (watermarks only
			// grow). We must mark the *set*, not just the picked queue — that
			// queue is the emptiest, so retiring only it would perversely close
			// the queue with the most room while leaving fuller ones open.
			//
			// A queue can't host the candidate when its gas limit lacks room for
			// E's worst-case reservation (txGasLimit), or for the installed E+V
			// footprint (clockGas + the 1-gas idle + V's slot) plus the gas the
			// candidate defers; a scalar-watermark queue has no sub-watermark
			// gaps to reclaim.
			for i := range p.queues {
				qf := &p.queues[i]
				if qf.gasLimitUsed()+txGasLimit > queueGasLimit ||
					qf.gasLimitUsed()+clockGas+1+validationGasPerTx+deferredGas > queueGasLimit {
					qf.isFull = true
				}
			}
		}
		return p.emitOrDefer(candidate)
	}

	if queueGasLimit > p.currentGasLimit {
		log.Info("Including large singleton txn", "Gas", txGasLimit)
		p.currentGasLimit = queueGasLimit
	}
	packed := PackedTx{
		Candidate: candidate,
		Execute:   Placement{WorkerID: q.workerID, StartGas: eStart, EndGas: eEnd},
		Validate:  Placement{WorkerID: q.workerID, StartGas: vStart, EndGas: vEnd},
	}
	p.insertPlaced(packed)
	// Advance the watermark past V plus a 1-gas gap, so a conflicting successor
	// appended here starts at afterValidation(V.startGas) and clears this tx's
	// commit version.
	q.gasUsed = vEnd + 1
	q.deferredGas += deferredGas
	q.writeSet.AddAll(candidate.Metadata.WriteSet)
	q.readSet.AddAll(candidate.Metadata.ReadSet)
	q.commWriteSet.AddAll(candidate.Metadata.CommWriteSet)
	return PushResult{CandidateIncluded: true}, nil
}

// pickQueue selects the worker to host both E and V, using only the per-queue
// access unions (no scan of placed).
//
// If the candidate conflicts with any queue, it returns the **busiest**
// conflicting queue — the conflicting queue with the highest `gasUsed`. That
// watermark dominates every conflicting predecessor's validation: any queue
// holding a conflicting predecessor is itself a conflicting queue, so its
// watermark is <= the busiest one's, and the busiest watermark already sits past
// that predecessor's V (see Correctness Argument). Appending E there therefore
// orders the candidate after *all* of its conflicts — co-location, no per-tx
// floor. A conflicting candidate is pinned to this queue: only the busiest
// conflicting queue is guaranteed to clear every conflict, so it must not be
// relocated to a less-loaded conflicting (or any non-conflicting) queue.
//
// With no conflict, it returns the least-loaded queue not yet marked full.
//
// Returns (queueIdx, hasConflict, ok). ok is false only when a non-conflicting
// candidate finds every queue marked full.
func (p *ConflictAwarePolicy) pickQueue(cand Candidate) (int, bool, bool) {
	busiest := -1
	for i := range p.queues {
		if !p.queues[i].conflicts(cand) {
			continue
		}
		// Selection is by gasUsed only (isFull is ignored): the busiest
		// conflicting queue is the one safe target, full or not. If it cannot
		// fit the candidate, the fit check defers — we never substitute a
		// less-loaded conflicting queue, which might not clear every conflict.
		if busiest == -1 || p.queues[i].gasUsed > p.queues[busiest].gasUsed ||
			(p.queues[i].gasUsed == p.queues[busiest].gasUsed && p.queues[i].workerID < p.queues[busiest].workerID) {
			busiest = i
		}
	}
	if busiest != -1 {
		return busiest, true, true
	}
	// Least-loaded is by gas limit used, not by clock: it is the gas limit used that decides
	// whether a queue can still host the candidate, so the fit check's "if the
	// least-loaded queue cannot, none can" holds only in that order. (The
	// conflicting pick above is by clock, because there it is the position that
	// has to clear the predecessors.)
	best := -1
	for i := range p.queues {
		if p.queues[i].isFull {
			continue
		}
		if best == -1 || p.queues[i].gasLimitUsed() < p.queues[best].gasLimitUsed() ||
			(p.queues[i].gasLimitUsed() == p.queues[best].gasLimitUsed() && p.queues[i].workerID < p.queues[best].workerID) {
			best = i
		}
	}
	if best == -1 {
		return 0, false, false
	}
	return best, false, true
}

// emitOrDefer emits the current block if every queue is marked full, otherwise
// defers the candidate for a later retry.
func (p *ConflictAwarePolicy) emitOrDefer(candidate Candidate) (PushResult, error) {
	if allQueuesFull(p.queues) {
		if len(p.placed) == 0 {
			return PushResult{}, fmt.Errorf("candidate at sequence %d does not fit on any worker", candidate.Sequence)
		}
		block, schedule := p.flush()
		return PushResult{EmittedBlock: block, EmittedSchedule: schedule}, nil
	}
	return PushResult{CandidateIncluded: false}, nil
}

// insertPlaced inserts a PackedTx into p.placed keeping the slice sorted
// ascending by Validate.StartGas, so resolveValCollisions can binary-search it.
func (p *ConflictAwarePolicy) insertPlaced(packed PackedTx) {
	at := sort.Search(len(p.placed), func(i int) bool {
		return p.placed[i].Validate.StartGas >= packed.Validate.StartGas
	})
	p.placed = append(p.placed, PackedTx{})
	copy(p.placed[at+1:], p.placed[at:len(p.placed)-1])
	p.placed[at] = packed
}

func (p *ConflictAwarePolicy) ForceEmitCurrent() (*PackedBlock, *blockexecutor.Schedule, error) {
	if len(p.placed) == 0 {
		return nil, nil, nil
	}
	block, schedule := p.flush()
	return block, schedule, nil
}

// flush materialises the emitted PackedBlock and matching schedule from
// p.placed, computes the per-worker QueueGasUsed summary, resets per-block
// state, and returns the pair.
func (p *ConflictAwarePolicy) flush() (*PackedBlock, *blockexecutor.Schedule) {
	gasLimit := p.constraints.GasLimit
	if p.currentGasLimit > gasLimit {
		gasLimit = p.currentGasLimit
	}
	block := PackedBlock{
		GasLimit:         gasLimit,
		Txs:              make([]PackedTx, len(p.placed)),
		QueueGasUsed:     make([]uint64, p.constraints.Workers),
		QueueDeferredGas: make([]uint64, p.constraints.Workers),
	}
	copy(block.Txs, p.placed)
	block.SortByValidatePosition()
	for w := range p.queues {
		block.QueueGasUsed[w] = p.queues[w].gasUsed
		block.QueueDeferredGas[w] = p.queues[w].deferredGas
	}
	schedule := scheduleFromBlock(&block)
	p.resetCurrent()
	return &block, schedule
}

func (p *ConflictAwarePolicy) resetCurrent() {
	p.queues = make([]conflictAwareQueueState, p.constraints.Workers)
	for i := range p.queues {
		p.queues[i] = conflictAwareQueueState{
			workerID:     i,
			writeSet:     make(AccessSet),
			readSet:      make(AccessSet),
			commWriteSet: make(AccessSet),
		}
	}
	// Clear contents before truncating: placed[:0] keeps the backing array,
	// whose tail slots would otherwise pin the just-emitted block's Candidates
	// (txState -> blockState, receipt) until overwritten.
	clear(p.placed)
	p.placed = p.placed[:0]
	p.currentGasLimit = p.constraints.GasLimit
}

func allQueuesFull(queues []conflictAwareQueueState) bool {
	if len(queues) == 0 {
		return false
	}
	for i := range queues {
		if !queues[i].isFull {
			return false
		}
	}
	return true
}

func (p *ConflictAwarePolicy) TotalGasLimit() uint64 {
	return p.constraints.GasLimit * p.constraints.Workers
}

func (p *ConflictAwarePolicy) GasLimit() uint64 {
	return p.constraints.GasLimit
}

func (p *ConflictAwarePolicy) NumWorkers() uint64 {
	return p.constraints.Workers
}
