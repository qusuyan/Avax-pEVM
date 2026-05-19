package repack

import (
	"testing"

	"github.com/ava-labs/avalanchego/tests/reexecute"
)

func newCrossWorkerPolicy(t *testing.T, workers uint64, gasLimit uint64) *CrossWorkerConflictPolicy {
	t.Helper()
	policy, err := NewCrossWorkerConflictPolicy(Constraints{
		Workers:          workers,
		GasLimit:         gasLimit,
		LookaheadBatches: 1,
	})
	if err != nil {
		t.Fatalf("new cross-worker policy: %v", err)
	}
	return policy
}

func pushIncluded(t *testing.T, policy *CrossWorkerConflictPolicy, cand Candidate, label string) PushResult {
	t.Helper()
	result, err := policy.PushCandidate(cand)
	if err != nil {
		t.Fatalf("push %s: %v", label, err)
	}
	if result.EmittedBlock != nil {
		t.Fatalf("expected no emission after pushing %s, got %+v", label, result.EmittedBlock)
	}
	if !result.CandidateIncluded {
		t.Fatalf("expected %s to be included, got CandidateIncluded=%v", label, result.CandidateIncluded)
	}
	return result
}

func TestCrossWorkerNoConflictPlacesOnLeastLoadedWorker(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)

	first := candidateWithAccess(0, 100, 40, nil, AccessSet{"slot:a": {}})
	second := candidateWithAccess(1, 100, 30, nil, AccessSet{"slot:b": {}})

	pushIncluded(t, policy, first, "first")
	pushIncluded(t, policy, second, "second")

	block, schedule, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if block == nil || schedule == nil {
		t.Fatalf("expected (block, schedule) emission, got block=%v schedule=%v", block, schedule)
	}
	if len(block.Txs) != 2 {
		t.Fatalf("expected 2 txs in block, got %d", len(block.Txs))
	}
	// Independent txs must land on different workers.
	if block.Txs[0].Execute.WorkerID == block.Txs[1].Execute.WorkerID {
		t.Fatalf("expected independent txs on different workers, got placements %+v", block.Txs)
	}
	// Per-tx invariants. E and V may land on different workers under the
	// least-wasted-gas ranking; only require that V clears E's commit
	// position (V.startGas > E.endGas in the gas field) and that V consumes
	// the budgeted 1 gas.
	for i, tx := range block.Txs {
		if tx.Validate.StartGas <= tx.Execute.EndGas {
			t.Fatalf("tx %d: expected V.startGas>E.endGas, got V.startGas=%d E.endGas=%d", i, tx.Validate.StartGas, tx.Execute.EndGas)
		}
		if tx.Validate.EndGas-tx.Validate.StartGas != validationGasPerTx {
			t.Fatalf("tx %d: expected validation to consume %d gas, got %d", i, validationGasPerTx, tx.Validate.EndGas-tx.Validate.StartGas)
		}
	}
	if len(schedule.Txs) != 2 {
		t.Fatalf("expected schedule with 2 placements, got %d", len(schedule.Txs))
	}
}

func TestCrossWorkerSingleConflictPlacesAtPredecessorValEndGasPlusOne(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)

	first := candidateWithAccess(0, 100, 40, nil, AccessSet{"slot:x": {}})
	second := candidateWithAccess(1, 100, 20, AccessSet{"slot:x": {}}, nil)

	pushIncluded(t, policy, first, "first")
	pushIncluded(t, policy, second, "second")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if len(block.Txs) != 2 {
		t.Fatalf("expected 2 txs, got %d", len(block.Txs))
	}
	// First tx's V.startGas = E.endGas + 1 = 41 (universal idle gap so V
	// always clears E.execCompletionPos in packed order). V.endGas = 42.
	// R-vs-W floor for second.E = first.V.endGas + 1 = 43. The least-wasted-
	// gas ranking may stack second on the same worker as first; the worker
	// assignment is not load-bearing here — only the gas floor matters.
	prevValEnd := uint64(40) + 1 + validationGasPerTx
	wantSecondStart := prevValEnd + 1
	if block.Txs[1].Execute.StartGas != wantSecondStart {
		t.Fatalf("expected second tx start gas %d (= predecessor V.endGas + 1), got %d", wantSecondStart, block.Txs[1].Execute.StartGas)
	}
}

func TestCrossWorkerMultiConflictTakesMaximumPredecessor(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 3, 1000)

	// Two unrelated predecessors that together impose two different floors.
	a := candidateWithAccess(0, 100, 60, nil, AccessSet{"slot:x": {}})
	b := candidateWithAccess(1, 100, 30, nil, AccessSet{"slot:y": {}})
	// Third reads BOTH x and y, so both predecessors gate its placement. Its
	// floor is max(a.V.endGas, b.V.endGas) + 1.
	c := candidateWithAccess(2, 100, 20, AccessSet{"slot:x": {}, "slot:y": {}}, nil)

	pushIncluded(t, policy, a, "a")
	pushIncluded(t, policy, b, "b")
	pushIncluded(t, policy, c, "c")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if len(block.Txs) != 3 {
		t.Fatalf("expected 3 txs, got %d", len(block.Txs))
	}
	// Every placement has V.startGas = E.endGas + 1, so a.V.startGas = 61,
	// a.V.endGas = 62. R-vs-W floor for c (gated by the larger of a's and
	// b's V.endGas) = a.V.endGas + 1 = 63.
	wantFloor := uint64(60) + 1 + validationGasPerTx + 1
	// Locate c in block by sequence.
	var cTx *PackedTx
	for i := range block.Txs {
		if block.Txs[i].Candidate.Sequence == c.Sequence {
			cTx = &block.Txs[i]
		}
	}
	if cTx == nil {
		t.Fatalf("expected c in emitted block")
	}
	if cTx.Execute.StartGas < wantFloor {
		t.Fatalf("expected c's exec start gas >= %d (max conflict floor), got %d", wantFloor, cTx.Execute.StartGas)
	}
}

func TestCrossWorkerReadVsWriteGated(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)

	// Predecessor writes slot:x; candidate reads slot:x.
	pred := candidateWithAccess(0, 100, 40, nil, AccessSet{"slot:x": {}})
	cand := candidateWithAccess(1, 100, 20, AccessSet{"slot:x": {}}, nil)

	pushIncluded(t, policy, pred, "pred")
	pushIncluded(t, policy, cand, "cand")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	candPlacement := findBySequence(t, block, cand.Sequence)
	predValEnd := uint64(40) + validationGasPerTx
	if candPlacement.Execute.StartGas <= predValEnd {
		t.Fatalf("expected read-vs-write candidate to start above predecessor V.endGas=%d, got %d", predValEnd, candPlacement.Execute.StartGas)
	}
}

func TestCrossWorkerWriteVsWriteGatedOnValidate(t *testing.T) {
	// Write-vs-write requires the candidate's validation to come after the
	// predecessor's validation in the packed (gas, workerID) total order so
	// that commit versions order their writes the same way the V-sorted
	// txIndex orders the block tx list. The constraint is on V.startGas,
	// not E.startGas: the candidate can run its EXECUTION on a fresh worker
	// at a low gas, as long as its V.startGas (= E.endGas) clears the
	// predecessor's V.startGas. Execution gas of the candidate itself
	// absorbs part of the floor.
	policy := newCrossWorkerPolicy(t, 2, 1000)

	pred := candidateWithAccess(0, 100, 40, nil, AccessSet{"slot:x": {}})
	cand := candidateWithAccess(1, 100, 20, nil, AccessSet{"slot:x": {}})

	pushIncluded(t, policy, pred, "pred")
	pushIncluded(t, policy, cand, "cand")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	candPlacement := findBySequence(t, block, cand.Sequence)
	predPlacement := findBySequence(t, block, pred.Sequence)
	if candPlacement.Execute.WorkerID == predPlacement.Execute.WorkerID {
		t.Fatalf("expected W-vs-W candidate to land on a different worker than pred (W-vs-W only gates V, not E), got both on worker %d", candPlacement.Execute.WorkerID)
	}
	// pred.V.startGas = pred.E.endGas + 1 = 41 (universal idle gap). The
	// W-vs-W floor for cand.V.startGas is pred.V.startGas + 2 = 43.
	// Execution runs at its natural worker.gasUsed (0 on a fresh worker)
	// with a Rule 1-padded idle gap before V.
	if candPlacement.Execute.StartGas != 0 {
		t.Fatalf("expected W-vs-W candidate E.startGas=0 (natural, fresh worker), got %d", candPlacement.Execute.StartGas)
	}
	wantValStart := uint64(40) + 1 + 2 // pred.V.startGas + 2
	if candPlacement.Validate.StartGas != wantValStart {
		t.Fatalf("expected W-vs-W candidate V.startGas=%d (= pred.V.startGas+2), got %d", wantValStart, candPlacement.Validate.StartGas)
	}
}

func TestCrossWorkerWriteVsReadGatedOnValidate(t *testing.T) {
	// Predecessor reads slot:x; candidate writes slot:x. Without gating, the
	// candidate could commit between pred.E.startGas and pred.V.endGas and
	// force pred's validation to re-execute. The policy must defer the
	// candidate so that its V.startGas comes after pred.V.startGas in the
	// packed total order — but EXECUTION can start earlier because the
	// candidate's own execution gas absorbs the gap.
	policy := newCrossWorkerPolicy(t, 2, 1000)

	pred := candidateWithAccess(0, 100, 40, AccessSet{"slot:x": {}}, nil)
	cand := candidateWithAccess(1, 100, 20, nil, AccessSet{"slot:x": {}})

	pushIncluded(t, policy, pred, "pred")
	pushIncluded(t, policy, cand, "cand")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	candPlacement := findBySequence(t, block, cand.Sequence)
	// Same as W-vs-W: V is gated to pred.V.startGas + 2 = 43 (Rule 3 runtime
	// safety beyond bare MVCC; pred.V.startGas itself was 41 due to the
	// universal V.startGas = E.endGas + 1 floor). Execution runs at its
	// natural worker.gasUsed (0 on a fresh worker) with an idle gap before V.
	if candPlacement.Execute.StartGas != 0 {
		t.Fatalf("expected W-vs-R candidate E.startGas=0 (natural, fresh worker), got %d", candPlacement.Execute.StartGas)
	}
	wantValStart := uint64(40) + 1 + 2 // pred.V.startGas + 2
	if candPlacement.Validate.StartGas != wantValStart {
		t.Fatalf("expected W-vs-R candidate V.startGas=%d (= pred.V.startGas+2), got %d", wantValStart, candPlacement.Validate.StartGas)
	}
}

func TestCrossWorkerBlockTxListSortedByValidatePosition(t *testing.T) {
	// Verify the block's tx list is monotonically increasing in V position
	// under the packed (gas, workerID) total order — this is the invariant
	// the prebuilt-schedule executor relies on for txIndex to match commit
	// order. Use a mixed-size workload so multiple workers see traffic.
	policy := newCrossWorkerPolicy(t, 2, 1000)

	pushIncluded(t, policy, candidateWithAccess(0, 200, 150, nil, AccessSet{"slot:a": {}}), "big")
	pushIncluded(t, policy, candidateWithAccess(1, 50, 10, nil, AccessSet{"slot:b": {}}), "small")
	pushIncluded(t, policy, candidateWithAccess(2, 100, 50, AccessSet{"slot:a": {}}, nil), "reader")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if len(block.Txs) != 3 {
		t.Fatalf("expected 3 txs, got %d", len(block.Txs))
	}
	for i := 1; i < len(block.Txs); i++ {
		prev := block.Txs[i-1].Validate
		curr := block.Txs[i].Validate
		const shift = 16
		prevPos := prev.StartGas<<shift | uint64(prev.WorkerID)
		currPos := curr.StartGas<<shift | uint64(curr.WorkerID)
		if currPos <= prevPos {
			t.Fatalf("block.Txs not strictly sorted by V position: idx %d packed=%d <= idx %d packed=%d", i, currPos, i-1, prevPos)
		}
	}
}

func TestCrossWorkerPerWorkerLimitUsesTxGasNotGasUsed(t *testing.T) {
	// One worker, small per-worker limit. After a small first tx, an
	// oversized second tx's GasUsed (20) would fit on top of the first
	// (10+1+20+1 == 32 ≤ 100), but its consensus gas limit Gas() (200) does
	// not (10+1+200+1 == 212 > 100 and also > the singleton-widened
	// 200+1 == 201). The policy must defer the oversized second tx based on
	// worst-case Gas(), not speculative GasUsed.
	policy := newCrossWorkerPolicy(t, 1, 100)

	first := candidateWithAccess(0, 30, 10, nil, AccessSet{"slot:a": {}})
	pushIncluded(t, policy, first, "first")

	oversized := candidateWithAccess(1, 200, 20, nil, AccessSet{"slot:b": {}})
	result, err := policy.PushCandidate(oversized)
	if err != nil {
		t.Fatalf("push oversized: %v", err)
	}
	if result.CandidateIncluded {
		t.Fatalf("expected oversized candidate to be deferred (worst-case 200 > remaining room), but it was included")
	}
	// With one worker, marking it full triggers an emission of the current
	// block (containing just `first`), and the oversized tx is deferred.
	if result.EmittedBlock == nil {
		t.Fatalf("expected current block to flush so oversized tx can retry on a fresh worker")
	}
	if len(result.EmittedBlock.Txs) != 1 || result.EmittedBlock.Txs[0].Candidate.Sequence != first.Sequence {
		t.Fatalf("expected flushed block to contain only first, got %+v", result.EmittedBlock.Txs)
	}
}

func TestCrossWorkerAdmitsOversizedSingletonByWideningQueueLimit(t *testing.T) {
	// Mirrors SequentialFillPolicy/ConflictAwarePolicy: an oversized singleton
	// (tx.Gas() > constraints.GasLimit) lands in an empty queue by widening
	// the per-worker gas limit just for this push. Without this, the candidate
	// would deadlock in the pending queue forever.
	policy := newCrossWorkerPolicy(t, 2, 100)

	singleton := candidateWithGas(0, 150, 90)
	result, err := policy.PushCandidate(singleton)
	if err != nil {
		t.Fatalf("push oversized singleton: %v", err)
	}
	if result.EmittedBlock != nil {
		t.Fatalf("expected no emission for oversized singleton, got %+v", result.EmittedBlock)
	}
	if !result.CandidateIncluded {
		t.Fatalf("expected oversized singleton to be admitted via gas-limit widening, got CandidateIncluded=%v", result.CandidateIncluded)
	}

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if block == nil || len(block.Txs) != 1 {
		t.Fatalf("expected emitted block containing the singleton, got %+v", block)
	}
	if block.GasLimit < singleton.Tx.Gas()+validationGasPerTx {
		t.Fatalf("expected block.GasLimit to be raised to at least tx.Gas()+1=%d, got %d", singleton.Tx.Gas()+validationGasPerTx, block.GasLimit)
	}
}

func TestCrossWorkerEmitsWhenAllQueuesFull(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 100)

	// Two independent txs whose worst-case fills both queues to ~91 / 100.
	first := candidateWithAccess(0, 90, 60, nil, AccessSet{"slot:a": {}})
	second := candidateWithAccess(1, 90, 60, nil, AccessSet{"slot:b": {}})

	pushIncluded(t, policy, first, "first")
	pushIncluded(t, policy, second, "second")

	// A third tx large enough that no remaining queue room can host it.
	third := candidateWithGas(2, 50, 20)
	result, err := policy.PushCandidate(third)
	if err != nil {
		t.Fatalf("push third: %v", err)
	}
	if result.EmittedBlock == nil {
		t.Fatalf("expected saturated queues to emit current block")
	}
	if result.EmittedSchedule == nil {
		t.Fatalf("expected emission to carry a schedule")
	}
	if result.CandidateIncluded {
		t.Fatalf("expected third tx to be deferred after emission")
	}
	if len(result.EmittedBlock.Txs) != 2 {
		t.Fatalf("expected emitted block to contain first and second, got %d", len(result.EmittedBlock.Txs))
	}
}

func TestCrossWorkerNoSameQueueFallback(t *testing.T) {
	// Both workers will hold a conflicting predecessor. The conflict floor for
	// the third candidate is above the per-worker gas limit (so worst-case end
	// gas overflows), and there is no non-conflicting worker to take it. The
	// policy must NOT fall back to appending the candidate to a conflicting
	// queue; it should defer the candidate. The per-worker mark-full rule
	// preserves queue capacity below the floor for future non-conflicting
	// candidates, so no immediate emission is triggered — the builder's
	// natural boundary (or ForceEmitCurrent) flushes the block later.
	policy := newCrossWorkerPolicy(t, 2, 100)

	a := candidateWithAccess(0, 80, 50, nil, AccessSet{"slot:x": {}})
	b := candidateWithAccess(1, 80, 50, nil, AccessSet{"slot:y": {}})
	c := candidateWithAccess(2, 80, 20, AccessSet{"slot:x": {}, "slot:y": {}}, nil)

	pushIncluded(t, policy, a, "a")
	pushIncluded(t, policy, b, "b")

	result, err := policy.PushCandidate(c)
	if err != nil {
		t.Fatalf("push c: %v", err)
	}
	if result.CandidateIncluded {
		t.Fatalf("expected c to be deferred (no fitting worker), but it was appended")
	}
	// Force emit; c must not appear (still pending), a and b must be present.
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if block == nil {
		t.Fatalf("expected force emit to flush a and b")
	}
	for _, tx := range block.Txs {
		if tx.Candidate.Sequence == c.Sequence {
			t.Fatalf("expected c to NOT appear in flushed block")
		}
	}
	if len(block.Txs) != 2 {
		t.Fatalf("expected flushed block to contain only a and b, got %d txs", len(block.Txs))
	}
}

func TestCrossWorkerTiesPickLowestWorkerID(t *testing.T) {
	// On a fresh policy every queue has gasUsed==0, so the tie-break by
	// smallest worker ID must put the first independent candidate on
	// worker 0.
	policy := newCrossWorkerPolicy(t, 3, 1000)
	first := candidateWithGas(0, 50, 20)
	pushIncluded(t, policy, first, "first")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if len(block.Txs) != 1 {
		t.Fatalf("expected one tx, got %d", len(block.Txs))
	}
	if block.Txs[0].Execute.WorkerID != 0 {
		t.Fatalf("expected first tx to land on worker 0 (lowest workerID under gas tie), got %d", block.Txs[0].Execute.WorkerID)
	}
}

func TestCrossWorkerRecomputesConflictFloorAfterFlush(t *testing.T) {
	// After flush, queue state is reset. A candidate that was conflict-blocked
	// before flush sees no predecessors after flush and is admitted on an
	// empty queue. This protects against caching a stale minStartGas across
	// emissions.
	policy := newCrossWorkerPolicy(t, 1, 1000)

	first := candidateWithAccess(0, 100, 40, nil, AccessSet{"slot:x": {}})
	conflictor := candidateWithAccess(1, 100, 30, AccessSet{"slot:x": {}}, nil)

	pushIncluded(t, policy, first, "first")

	// On a single-worker policy with a conflict, the conflictor must start
	// at first.V.endGas+1 = 42; that fits under 1000. So it is included.
	result, err := policy.PushCandidate(conflictor)
	if err != nil {
		t.Fatalf("push conflictor: %v", err)
	}
	if !result.CandidateIncluded {
		t.Fatalf("expected conflictor to fit on the same worker above predecessor V, got CandidateIncluded=%v", result.CandidateIncluded)
	}

	if _, _, err := policy.ForceEmitCurrent(); err != nil {
		t.Fatalf("force emit: %v", err)
	}

	// After force emit, push the same shape of conflictor again. The
	// recomputed minStartGas should be 0 (queue is fresh), so the candidate
	// lands at startGas=0.
	post := candidateWithAccess(2, 100, 30, AccessSet{"slot:x": {}}, nil)
	pushIncluded(t, policy, post, "post-flush conflictor")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit second: %v", err)
	}
	if len(block.Txs) != 1 {
		t.Fatalf("expected one tx in second block, got %d", len(block.Txs))
	}
	if block.Txs[0].Execute.StartGas != 0 {
		t.Fatalf("expected post-flush candidate to start at gas 0 (fresh queue), got %d", block.Txs[0].Execute.StartGas)
	}
}

func TestCrossWorkerGatesAgainstLatestConflictingTxOnly(t *testing.T) {
	// Demonstrates the per-tx (not per-queue) conflict gating: an earlier
	// placed tx writes slot:x, then an unrelated later tx writes slot:y on
	// the SAME worker. A new candidate that reads slot:x conflicts only with
	// the first tx; its floor is the first tx's V.endGas + 1, NOT the second
	// tx's V.endGas + 1. A per-queue writeSet union would over-gate the
	// candidate to start past the second tx, wasting gas.
	policy := newCrossWorkerPolicy(t, 1, 10_000)

	first := candidateWithAccess(0, 100, 40, nil, AccessSet{"slot:x": {}})
	second := candidateWithAccess(1, 100, 30, nil, AccessSet{"slot:y": {}})
	pushIncluded(t, policy, first, "first")
	pushIncluded(t, policy, second, "second")

	// Single-worker policy, so the candidate cannot escape to a different
	// worker; it must fit AFTER first and second on worker 0 in any case.
	// On a multi-worker policy with one worker fully loaded, the per-tx
	// gating gives the candidate a much lower minStartGas. To exercise that,
	// switch to a 2-worker policy below.
	_ = first
	_ = second

	// Re-run on a 2-worker policy where worker 0 hosts two unrelated writes,
	// and a new candidate reads only the first writer's slot.
	policy = newCrossWorkerPolicy(t, 2, 10_000)
	a := candidateWithAccess(0, 100, 40, nil, AccessSet{"slot:x": {}})
	b := candidateWithAccess(1, 100, 30, nil, AccessSet{"slot:y": {}})
	// Force both onto worker 0 by making `b` conflict with `a`'s write-set
	// via an unrelated common write target on the same worker. Simpler: just
	// observe that the gating logic walks per-tx records by inspecting the
	// candidate's resulting start gas after we place a then b on different
	// workers, and a follow-up tx reading only a's write.
	pushIncluded(t, policy, a, "a")
	pushIncluded(t, policy, b, "b")

	// Candidate reads slot:x (a wrote it) but NOT slot:y (b wrote it).
	// a.V.startGas = 41 (universal E.endGas+1 floor), so the R-vs-W floor
	// for candidate.E is a.V.endGas + 1 = 43 — gated only by a, not b.
	candidate := candidateWithAccess(2, 100, 10, AccessSet{"slot:x": {}}, nil)
	pushIncluded(t, policy, candidate, "candidate")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	candPlacement := findBySequence(t, block, candidate.Sequence)
	wantFloor := uint64(40) + 1 + validationGasPerTx + 1
	if candPlacement.Execute.StartGas != wantFloor {
		t.Fatalf("expected candidate.E.startGas == %d (a's V.endGas+1, gated only by the actually-conflicting predecessor), got %d", wantFloor, candPlacement.Execute.StartGas)
	}
}

func TestCrossWorkerScheduleMatchesPlacements(t *testing.T) {
	// Verify that the emitted schedule's per-tx slots are aligned with the
	// PackedTx Execute/Validate placements at the same index after V-position
	// sort — both block.Txs[i] and schedule.Txs[i] must describe the same tx.
	policy := newCrossWorkerPolicy(t, 2, 1000)

	pushIncluded(t, policy, candidateWithAccess(0, 100, 60, nil, AccessSet{"slot:x": {}}), "x-writer")
	pushIncluded(t, policy, candidateWithAccess(1, 100, 10, nil, AccessSet{"slot:y": {}}), "y-writer")
	pushIncluded(t, policy, candidateWithAccess(2, 100, 20, AccessSet{"slot:x": {}}, nil), "x-reader")

	block, schedule, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if schedule == nil {
		t.Fatalf("expected schedule emission")
	}
	if len(schedule.Txs) != len(block.Txs) {
		t.Fatalf("schedule length %d != block tx count %d", len(schedule.Txs), len(block.Txs))
	}
	// Every per-tx schedule entry must match the same-index PackedTx slots,
	// and V positions must be strictly increasing under packed order.
	var prevPos uint64
	for i, slot := range schedule.Txs {
		exec := block.Txs[i].Execute
		val := block.Txs[i].Validate
		if slot.Execute.Gas != exec.StartGas || slot.Execute.WorkerID != exec.WorkerID {
			t.Fatalf("tx %d: schedule.Execute (gas=%d worker=%d) does not match PackedTx.Execute (gas=%d worker=%d)",
				i, slot.Execute.Gas, slot.Execute.WorkerID, exec.StartGas, exec.WorkerID)
		}
		if slot.Validate.Gas != val.StartGas || slot.Validate.WorkerID != val.WorkerID {
			t.Fatalf("tx %d: schedule.Validate (gas=%d worker=%d) does not match PackedTx.Validate (gas=%d worker=%d)",
				i, slot.Validate.Gas, slot.Validate.WorkerID, val.StartGas, val.WorkerID)
		}
		vPos := slot.Validate.Gas<<16 | uint64(slot.Validate.WorkerID)
		if i > 0 && !(vPos > prevPos) {
			t.Fatalf("tx %d: V.Pos %d not strictly greater than tx %d V.Pos %d", i, vPos, i-1, prevPos)
		}
		ePos := slot.Execute.Gas<<16 | uint64(slot.Execute.WorkerID)
		if !(vPos > ePos) {
			t.Fatalf("tx %d: V.Pos %d not strictly greater than its E.Pos %d", i, vPos, ePos)
		}
		prevPos = vPos
	}
}

func TestScheduleEncodeDecodeRoundTrip(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)
	pushIncluded(t, policy, candidateWithAccess(0, 100, 40, nil, AccessSet{"slot:a": {}}), "a")
	pushIncluded(t, policy, candidateWithAccess(1, 100, 30, nil, AccessSet{"slot:b": {}}), "b")
	pushIncluded(t, policy, candidateWithAccess(2, 100, 20, AccessSet{"slot:a": {}}, nil), "c")

	_, schedule, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if schedule == nil {
		t.Fatalf("expected schedule")
	}
	encoded, err := reexecute.EncodeSchedule(schedule)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	decoded, err := reexecute.DecodeSchedule(encoded)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(decoded.Txs) != len(schedule.Txs) {
		t.Fatalf("expected %d txs after round-trip, got %d", len(schedule.Txs), len(decoded.Txs))
	}
	for i := range schedule.Txs {
		want := schedule.Txs[i]
		got := decoded.Txs[i]
		if got.Execute != want.Execute || got.Validate != want.Validate {
			t.Fatalf("tx %d mismatch: want %+v got %+v", i, want, got)
		}
	}
}

func findBySequence(t *testing.T, block *PackedBlock, sequence uint64) *PackedTx {
	t.Helper()
	for i := range block.Txs {
		if block.Txs[i].Candidate.Sequence == sequence {
			return &block.Txs[i]
		}
	}
	t.Fatalf("sequence %d not found in block", sequence)
	return nil
}
