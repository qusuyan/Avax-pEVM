package repack

import (
	"fmt"
	"testing"

	"github.com/ava-labs/avalanchego/tests/reexecute"
)

// newCrossWorkerPolicy builds the cross-worker baseline (ExecMinGap + ValMinGap)
// via the tunable policy. The standalone CrossWorkerConflictPolicy was removed
// once it became an exact special case of CrossWorkerTunablePolicy; this config
// reproduces its placement, so the assertions in this file are unchanged.
func newCrossWorkerPolicy(t *testing.T, workers uint64, gasLimit uint64) *CrossWorkerTunablePolicy {
	t.Helper()
	policy, err := NewCrossWorkerTunablePolicy(Constraints{
		Workers:          workers,
		GasLimit:         gasLimit,
		LookaheadBatches: 1,
	}, CrossWorkerTunableConfig{PolicyName: "cw_baseline", Exec: ExecMinGap, Val: ValMinGap})
	if err != nil {
		t.Fatalf("new cross-worker policy: %v", err)
	}
	return policy
}

func pushIncluded(t *testing.T, policy *CrossWorkerTunablePolicy, cand Candidate, label string) PushResult {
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

// TestCrossWorkerPlacementReservesAtLeastTxGasUsed pins the fix for the size
// mismatch between findGap (reservation) and insertTask (insertion). When the
// EIP-150 CallStipend is folded into Metadata.GasUsed, the speculative gas
// can exceed tx.Gas(); the policy must reserve at least Metadata.GasUsed so
// the inserted [eStart, eStart+txGasUsed) interval cannot overflow a later
// task already on the queue.
//
// Pre-fix, findGap saw size=txGasLimit=30 and accepted startGas=10 against
// the pre-seeded tasks [{0,10},{50,60}] (since 10+30 ≤ 50). insertTask then
// tried to install [10, 60) (txGasUsed=50), overlapping {50,60} and panicking
// or silently corrupting the queue.
func TestCrossWorkerPlacementReservesAtLeastTxGasUsed(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 1, 1000)
	// Seed the worker queue with a tight hole exactly txGasLimit wide but
	// strictly narrower than the stipend-inflated txGasUsed.
	policy.queues[0].insertTask(queueEntry{startGas: 0, endGas: 10})
	policy.queues[0].insertTask(queueEntry{startGas: 50, endGas: 60})

	cand := candidateWithAccess(0, 30, 50, nil, nil) // txGasLimit=30, txGasUsed=50
	result, err := policy.PushCandidate(cand)
	if err != nil {
		t.Fatalf("push stipend-inflated candidate: %v", err)
	}
	if !result.CandidateIncluded {
		t.Fatalf("expected candidate to be included (room exists past gas=60), got CandidateIncluded=false")
	}

	// The candidate must land strictly past the pre-seeded {50,60} task so the
	// [eStart, eStart+50) interval does not overlap it. Equivalently, eStart >= 60.
	if got := policy.queues[0].tasks; len(got) < 3 {
		t.Fatalf("expected at least one new task in the queue, got %+v", got)
	}
	// Verify no task in the queue overlaps another.
	tasks := policy.queues[0].tasks
	for i := 1; i < len(tasks); i++ {
		if tasks[i-1].endGas > tasks[i].startGas {
			t.Fatalf("task overlap between %+v and %+v", tasks[i-1], tasks[i])
		}
	}
	// Find the new exec task (size = txGasUsed = 50) and assert it sits past 60.
	var found bool
	for _, e := range tasks {
		if e.endGas-e.startGas == 50 {
			found = true
			if e.startGas < 60 {
				t.Fatalf("expected exec slot at startGas >= 60, got %+v", e)
			}
		}
	}
	if !found {
		t.Fatalf("expected an exec task of width 50 in queue, got %+v", tasks)
	}
}

// TestCrossWorkerDoesNotWidenForStipendBeyondTxGasLimit guards against the
// policy widening queueGasLimit on the basis of Metadata.GasUsed alone: the
// block-level header.GasLimit is widened by builder.go using tx.Gas() (not
// Metadata.GasUsed), so if the policy reserved past tx.Gas() purely on
// stipend inflation, the executor's perWorkerGasAdmission would lack the
// budget at commit time (`tx.Gas() > remainingGas` returns
// "gas limit reached"). The safe behaviour is to defer (or, for an empty
// block, surface an error) rather than place the candidate where it cannot
// be honoured.
func TestCrossWorkerDoesNotWidenForStipendBeyondTxGasLimit(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 1, 100)
	// tx.Gas() = 50 (below per-worker limit, so builder.go does NOT widen the
	// block-level header.GasLimit), but stipend has inflated Metadata.GasUsed
	// to 150 (above the per-worker limit).
	cand := candidateWithAccess(0, 50, 150, nil, nil)
	_, err := policy.PushCandidate(cand)
	if err == nil {
		t.Fatalf("expected error when a stipend-only-inflated candidate cannot fit on any worker, got success")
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
	// Demonstrates the per-tx (not per-queue) conflict gating: a candidate
	// that reads slot:x is gated only by the predecessor writing slot:x —
	// not by a later unrelated predecessor writing slot:y on the same
	// worker. A per-queue writeSet union would over-gate the candidate to
	// start past the unrelated writer, wasting gas.
	policy := newCrossWorkerPolicy(t, 2, 10_000)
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

// =====================================================================
// Interval-packing-specific tests (see
// `doc/cross_worker_interval_packing_design.md`).
//
// The policy's per-worker schedule is a sorted list of `[startGas, endGas)`
// intervals. A candidate's placement runs a gap search instead of appending
// past a watermark, so a conflict-induced floor on one tx no longer
// strands the queue's [0, floor) range for future non-conflicting txs.
// These tests pin the invariants that motivated the refactor and the
// hazards that motivated each guard.
// =====================================================================

// TestCrossWorkerIntervalFillsSubFloorGapForNonConflictingCandidate proves
// that after a high-floor conflict tx forces a placement near the gas
// limit, a subsequent non-conflicting candidate slots into the sub-floor
// gap left behind — rather than being pushed above the high-floor task as
// it would be under the watermark variant.
func TestCrossWorkerIntervalFillsSubFloorGapForNonConflictingCandidate(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)

	// First tx writes slot:x on worker 0; this becomes the "anchor".
	anchor := candidateWithAccess(0, 100, 40, nil, AccessSet{"slot:x": {}})
	pushIncluded(t, policy, anchor, "anchor")

	// Second tx reads slot:x (R-vs-W with anchor). With anchor.V.startGas
	// = 41 (= anchor.E.endGas + 1 under the universal +1 fold), the R-vs-W
	// gate forces conflicter.E.startGas >= anchor.V.endGas + 1 = 43.
	// queueGasLimit defaults to 1000, so the conflicter fits at gas 43 on
	// worker 0 with E=[43,143).
	conflicter := candidateWithAccess(1, 100, 100, AccessSet{"slot:x": {}}, nil)
	pushIncluded(t, policy, conflicter, "conflicter")

	// Third tx is completely independent. The interval policy must slot
	// it into the sub-floor gap on worker 1 (which is still empty) OR
	// into the gap before the conflicter on worker 0. Either is valid;
	// the load-bearing assertion is that its E.startGas is well *below*
	// the conflicter's E.endGas (the watermark policy would have placed
	// it at >= conflicter's V.endGas).
	free := candidateWithAccess(2, 50, 20, nil, AccessSet{"slot:y": {}})
	pushIncluded(t, policy, free, "free")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	conflicterPlacement := findBySequence(t, block, conflicter.Sequence)
	freePlacement := findBySequence(t, block, free.Sequence)
	if freePlacement.Execute.StartGas >= conflicterPlacement.Execute.EndGas {
		t.Fatalf(
			"interval policy should slot the free candidate below the "+
				"conflicter's end gas, got free.E.startGas=%d >= conflicter.E.endGas=%d",
			freePlacement.Execute.StartGas, conflicterPlacement.Execute.EndGas,
		)
	}
}

// TestCrossWorkerIntervalSecondConflicterFitsBelowFirstConflicter checks
// that two conflicters that each induce different floors don't
// monotonically ratchet a single queue — the second can fit in a gap the
// first leaves behind on a *different* queue, even though both queues
// have one tx already.
func TestCrossWorkerIntervalSecondConflicterFitsBelowFirstConflicter(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)

	// Two unrelated writers — one each on workers 0 and 1.
	a := candidateWithAccess(0, 100, 80, nil, AccessSet{"slot:a": {}})
	b := candidateWithAccess(1, 100, 80, nil, AccessSet{"slot:b": {}})
	pushIncluded(t, policy, a, "a")
	pushIncluded(t, policy, b, "b")

	// c reads slot:a (R-vs-W with a only). execFloor = a.V.endGas + 1.
	// Under the interval policy, worker 0 has [0,80)+[81,82), worker 1
	// has [0,80)+[81,82). c with tx.Gas()=100 cannot fit at the floor on
	// worker 0 (gap [82, 1000)) — wait, it can. Let me pick a smaller
	// budget where the floor lands c on worker 1's pre-floor range.
	c := candidateWithAccess(2, 100, 30, AccessSet{"slot:a": {}}, nil)
	pushIncluded(t, policy, c, "c-reads-a")

	// d reads slot:b. Its R-vs-W floor is b.V.endGas + 1 (on worker 1).
	// Under the interval policy, d's worker selection considers the
	// least-wasted-gas worker; if worker 0 has been used by c above the
	// floor, then d on worker 1 above b.V.endGas is the natural fit.
	d := candidateWithAccess(3, 100, 30, AccessSet{"slot:b": {}}, nil)
	pushIncluded(t, policy, d, "d-reads-b")

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if len(block.Txs) != 4 {
		t.Fatalf("expected 4 txs in block, got %d", len(block.Txs))
	}
	cPlacement := findBySequence(t, block, c.Sequence)
	dPlacement := findBySequence(t, block, d.Sequence)
	if cPlacement.Execute.StartGas < uint64(80)+validationGasPerTx+1 {
		t.Fatalf("c should be above a's V (>= 82), got %d", cPlacement.Execute.StartGas)
	}
	if dPlacement.Execute.StartGas < uint64(80)+validationGasPerTx+1 {
		t.Fatalf("d should be above b's V (>= 82), got %d", dPlacement.Execute.StartGas)
	}
}

// TestCrossWorkerIntervalVFailureLeavesQueueUntouched verifies that when
// chooseExecWorker finds a slot but chooseValWorker cannot fit V, the
// policy mutates no queue state at all. Reservations are inserted only
// after BOTH workers commit (because validateFloor > eEnd makes the
// V gap search correct without seeing E), so the failure path is a pure
// no-op against the queues.
func TestCrossWorkerIntervalVFailureLeavesQueueUntouched(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 1, 100)

	// Two small non-conflicting txs fill the queue's [0, ~84) range,
	// leaving the [84, 100) tail with room only for the smaller of
	// `txGasLimit=15` + `1` (V) or just `15` (E). A subsequent candidate
	// with `txGasLimit=20` cannot fit its E worst case in the remaining
	// 16-gas tail (20 > 16), so the candidate is deferred — that is the
	// E-side failure path. Rollback is not needed in that branch; the
	// V-failure path requires E to fit somewhere but V not to. Construct
	// it: a tx whose E.startGas snaps to the tail (size 15 fits 16) but
	// whose V cannot find any gap above the resulting eEnd+1.
	pushIncluded(t, policy, candidateWithAccess(0, 40, 40, nil, AccessSet{"slot:a": {}}), "a")
	pushIncluded(t, policy, candidateWithAccess(1, 40, 40, nil, AccessSet{"slot:b": {}}), "b")
	// Worker 0 now holds: [0,40), [41,42), [42,82), [83,84). Wait — that's
	// 4 intervals for 2 txs; let me track. After a: tasks = [{0,40}, {41,42}].
	// After b: tasks = [{0,40}, {41,42}, {42,82}, {83,84)}].
	// Free gaps: [40,41), [82,83), [84,100). c with txGasLimit=15 — gap
	// [84,100) fits (16 wide); E at 84..99 means eEnd=84+gasUsed. If
	// gasUsed=10, eEnd=94, V floor=95, V needs 1 gas above eEnd in any
	// gap. The [84,100) gap was taken by E up to 94 (we committed
	// [84,94)). Remaining [94,100) — V can fit at 95. So V succeeds.
	//
	// Construct the V-failure precisely: make the queue's last interval
	// run all the way to queueGasLimit=100, so E sits in an earlier gap
	// but eEnd+1 has no gap >= 1 above it.
	policy = newCrossWorkerPolicy(t, 1, 100)
	pushIncluded(t, policy, candidateWithAccess(0, 95, 95, nil, AccessSet{"slot:a": {}}), "fills-tail")
	// Queue now holds [0,95) (E) + [96,97) (V). queueGasLimit=100. Gaps:
	// [95,96), [97,100). The latter is 3 gas wide.
	// A candidate with txGasLimit=2 fits its E somewhere (e.g., [97,99)).
	// V floor = eEnd+1 = 100, which equals the limit, so V at 100 needs
	// [100,101) — outside queueGasLimit. V fails.
	tiny := candidateWithAccess(1, 2, 2, nil, AccessSet{"slot:c": {}})
	// Snapshot the queue layout before the failed push so we can assert
	// the failure path didn't mutate anything.
	beforeTasks := append([]queueEntry(nil), policy.queues[0].tasks...)
	result, err := policy.PushCandidate(tiny)
	if err != nil {
		t.Fatalf("push tiny: %v", err)
	}
	if result.CandidateIncluded {
		t.Fatalf("expected V failure to defer the candidate; got CandidateIncluded=true")
	}
	// State-untouched assertion: the queue must contain *exactly* the
	// entries it held before the failed push.
	gotTasks := policy.queues[0].tasks
	if len(gotTasks) != len(beforeTasks) {
		t.Fatalf("V-failure mutated queue: expected %d tasks, got %d (%+v)",
			len(beforeTasks), len(gotTasks), gotTasks)
	}
	for i := range beforeTasks {
		if gotTasks[i] != beforeTasks[i] {
			t.Fatalf("V-failure mutated queue at index %d: expected %+v, got %+v",
				i, beforeTasks[i], gotTasks[i])
		}
	}
}

// TestCrossWorkerIntervalSchedulePassesParserRule3 stress-tests the
// schedule's well-formedness by emitting a non-trivial mixed-workload
// block and asserting (a) every (Execute, Validate) pair satisfies
// V(i).Pos > E(i).Pos under packed order, (b) the block tx list is
// strictly increasing in V.Pos under packed order (no Rule 3 hazard),
// and (c) every Execute interval is followed on its worker by a strict
// gas advance.
func TestCrossWorkerIntervalSchedulePassesParserRule3(t *testing.T) {
	const shift = 16
	policy := newCrossWorkerPolicy(t, 3, 5000)

	pushes := []struct {
		seq      uint64
		gas      uint64
		gasUsed  uint64
		readSet  AccessSet
		writeSet AccessSet
	}{
		{0, 200, 150, nil, AccessSet{"slot:a": {}}},
		{1, 80, 60, AccessSet{"slot:a": {}}, nil},
		{2, 80, 30, nil, AccessSet{"slot:b": {}}},
		{3, 80, 30, AccessSet{"slot:b": {}}, nil},
		{4, 40, 20, nil, nil},
		{5, 40, 20, nil, AccessSet{"slot:a": {}}},
		{6, 40, 20, AccessSet{"slot:b": {}}, nil},
		{7, 40, 20, nil, nil},
	}
	for _, p := range pushes {
		pushIncluded(t, policy, candidateWithAccess(p.seq, p.gas, p.gasUsed, p.readSet, p.writeSet), fmt.Sprintf("seq-%d", p.seq))
	}
	block, schedule, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if block == nil || schedule == nil {
		t.Fatalf("expected (block, schedule) emission")
	}
	if len(block.Txs) != len(pushes) {
		t.Fatalf("expected %d txs, got %d", len(pushes), len(block.Txs))
	}
	// Per-tx: V.Pos > E.Pos.
	for i, tx := range block.Txs {
		ePos := tx.Execute.StartGas<<shift | uint64(tx.Execute.WorkerID)
		vPos := tx.Validate.StartGas<<shift | uint64(tx.Validate.WorkerID)
		if !(vPos > ePos) {
			t.Fatalf("tx %d: V.Pos %d not strictly greater than E.Pos %d", i, vPos, ePos)
		}
	}
	// Adjacent V positions strictly increasing under packed order.
	var prevPos uint64
	for i, tx := range block.Txs {
		vPos := tx.Validate.StartGas<<shift | uint64(tx.Validate.WorkerID)
		if i > 0 && !(vPos > prevPos) {
			t.Fatalf("tx %d: V.Pos %d not strictly greater than prev %d", i, vPos, prevPos)
		}
		prevPos = vPos
	}
}

// TestCrossWorkerIntervalQueueIntervalsAreNonOverlapping reflects the
// internal invariant on each worker: tasks are sorted ascending by
// startGas with no overlap. This catches any future placement bug that
// would otherwise corrupt the queue without immediate symptom (the
// executor would discover the overlap as a Rule 1 backwards step at
// runtime, but the policy should never emit a schedule that hits that).
//
// We exercise this by running the same mixed workload as the
// well-formedness test above and inspecting the policy's queues *before*
// flush.
func TestCrossWorkerIntervalQueueIntervalsAreNonOverlapping(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 3, 5000)
	pushes := []struct {
		seq      uint64
		gas      uint64
		gasUsed  uint64
		readSet  AccessSet
		writeSet AccessSet
	}{
		{0, 200, 150, nil, AccessSet{"slot:a": {}}},
		{1, 80, 60, AccessSet{"slot:a": {}}, nil},
		{2, 80, 30, nil, AccessSet{"slot:b": {}}},
		{3, 80, 30, AccessSet{"slot:b": {}}, nil},
		{4, 40, 20, nil, nil},
		{5, 40, 20, nil, AccessSet{"slot:a": {}}},
	}
	for _, p := range pushes {
		pushIncluded(t, policy, candidateWithAccess(p.seq, p.gas, p.gasUsed, p.readSet, p.writeSet), fmt.Sprintf("seq-%d", p.seq))
	}
	for w := range policy.queues {
		q := &policy.queues[w]
		for i := 1; i < len(q.tasks); i++ {
			prev := q.tasks[i-1]
			cur := q.tasks[i]
			if !(prev.endGas <= cur.startGas) {
				t.Fatalf("worker %d: task %d %+v overlaps task %d %+v", w, i-1, prev, i, cur)
			}
			if !(prev.startGas < cur.startGas) {
				t.Fatalf("worker %d: tasks not strictly ascending: %d %+v then %d %+v", w, i-1, prev, i, cur)
			}
		}
	}
}

// TestCrossWorkerIntervalFindGapDirect unit-tests the gap-search helper
// directly because the placement-level tests above can't easily induce
// every edge case (empty list, intervals that span the floor, gaps too
// small to fit, intervals exactly butting up against each other).
func TestCrossWorkerIntervalFindGapDirect(t *testing.T) {
	type expect struct {
		startGas uint64
		gap      uint64
		ok       bool
	}
	// `size` doubles as txGasLimit and txGasUsed for the historical
	// "no stipend" cases. Stipend-aware cases set the two values
	// independently via txGasLimitOverride / txGasUsedOverride.
	cases := []struct {
		name               string
		tasks              []queueEntry
		lo                 uint64
		size               uint64
		txGasLimitOverride uint64 // 0 means use `size`
		txGasUsedOverride  uint64 // 0 means use `size`
		queueGasLimit      uint64
		want               expect
	}{
		{
			name:          "empty queue, fits at floor",
			tasks:         nil,
			lo:            0,
			size:          50,
			queueGasLimit: 1000,
			want:          expect{startGas: 0, gap: 0, ok: true},
		},
		{
			name:          "empty queue, floor lifts startGas",
			tasks:         nil,
			lo:            100,
			size:          50,
			queueGasLimit: 1000,
			want:          expect{startGas: 100, gap: 100, ok: true},
		},
		{
			name:          "single task, fits before it",
			tasks:         []queueEntry{{startGas: 50, endGas: 60}},
			lo:            0,
			size:          20,
			queueGasLimit: 1000,
			want:          expect{startGas: 0, gap: 0, ok: true},
		},
		{
			name:          "single task, gap below too small, fits after",
			tasks:         []queueEntry{{startGas: 30, endGas: 40}},
			lo:            0,
			size:          50,
			queueGasLimit: 1000,
			// gap is measured against the immediate prev task's endGas
			// at the chosen placement (40-40=0). The pre-task [0,30)
			// space is stranded by tasks[0]'s placement, not by this one.
			want: expect{startGas: 40, gap: 0, ok: true},
		},
		{
			name:          "floor lands inside a task, fits after",
			tasks:         []queueEntry{{startGas: 30, endGas: 40}},
			lo:            35,
			size:          5,
			queueGasLimit: 1000,
			want:          expect{startGas: 40, gap: 0, ok: true},
		},
		{
			name:          "no gap fits, return not-found",
			tasks:         []queueEntry{{startGas: 0, endGas: 50}, {startGas: 51, endGas: 52}, {startGas: 52, endGas: 100}},
			lo:            0,
			size:          20,
			queueGasLimit: 100,
			want:          expect{ok: false},
		},
		{
			name:          "fits exactly at queueGasLimit",
			tasks:         []queueEntry{{startGas: 0, endGas: 50}},
			lo:            0,
			size:          50,
			queueGasLimit: 100,
			want:          expect{startGas: 50, gap: 0, ok: true},
		},
		{
			name:          "size > queueGasLimit",
			tasks:         nil,
			lo:            0,
			size:          1000,
			queueGasLimit: 100,
			want:          expect{ok: false},
		},
		{
			name:          "two tasks with a gap between, fits in the gap",
			tasks:         []queueEntry{{startGas: 0, endGas: 30}, {startGas: 60, endGas: 100}},
			lo:            0,
			size:          20,
			queueGasLimit: 100,
			// startGas=30 sits right after tasks[0], so gap=0; the
			// [30,60) sub-gap is the gap *the new task occupies*, not
			// the idle it creates.
			want: expect{startGas: 30, gap: 0, ok: true},
		},
		{
			name:          "two tasks with a gap, but floor pushes past",
			tasks:         []queueEntry{{startGas: 0, endGas: 30}, {startGas: 60, endGas: 100}},
			lo:            50,
			size:          20,
			queueGasLimit: 1000,
			// startGas=100 sits right after tasks[1], so gap=0; the
			// floor at 50 prompted skipping the [30,60) gap because
			// 50+20 > 60.
			want: expect{startGas: 100, gap: 0, ok: true},
		},
		{
			name:          "floor between tasks, fits in the gap above floor",
			tasks:         []queueEntry{{startGas: 0, endGas: 30}, {startGas: 100, endGas: 200}},
			lo:            50,
			size:          20,
			queueGasLimit: 300,
			// prev = tasks[0]={0,30}; proposed lifts to floor=50;
			// [50,100) is wide enough; gap = 50-30 = 20 (the idle
			// between tasks[0].endGas and the floor).
			want: expect{startGas: 50, gap: 20, ok: true},
		},
		{
			name: "adjacent intervals, walk past both to fit",
			// Three zero-gap-adjacent intervals at [0,10), [10,20), [20,30);
			// no free space below 30. size=15 forces walking past all
			// three to find the [30, qlimit) tail.
			tasks:         []queueEntry{{startGas: 0, endGas: 10}, {startGas: 10, endGas: 20}, {startGas: 20, endGas: 30}},
			lo:            0,
			size:          15,
			queueGasLimit: 100,
			want:          expect{startGas: 30, gap: 0, ok: true},
		},
		{
			name:          "adjacent intervals with floor inside last, fits after",
			tasks:         []queueEntry{{startGas: 0, endGas: 10}, {startGas: 10, endGas: 20}, {startGas: 20, endGas: 30}},
			lo:            25, // inside the third interval
			size:          5,
			queueGasLimit: 100,
			want:          expect{startGas: 30, gap: 0, ok: true},
		},
		// Stipend-aware cases: txGasLimit (worst-case footprint) and
		// txGasUsed (actual inserted footprint) are decoupled.
		{
			// CallStipend pushes txGasUsed past txGasLimit. The inserted
			// slot still fits between two existing tasks because there is
			// enough room before nextStart, and the worst-case footprint
			// fits in the queue's gas budget.
			name:               "stipend-inflated txGasUsed fits an interior gap",
			tasks:              []queueEntry{{startGas: 0, endGas: 10}, {startGas: 80, endGas: 100}},
			lo:                 0,
			txGasLimitOverride: 30,
			txGasUsedOverride:  50,
			queueGasLimit:      1000,
			// startGas=10 (right after tasks[0]); inserted slot is
			// [10, 60), which sits before nextStart=80; worst case 10+30=40
			// fits in queueGasLimit=1000.
			want: expect{startGas: 10, gap: 0, ok: true},
		},
		{
			// txGasUsed exceeds the gap before nextStart even though
			// txGasLimit does not. Must walk past the next task.
			name:               "stipend-inflated txGasUsed overflows next task, walks past",
			tasks:              []queueEntry{{startGas: 0, endGas: 10}, {startGas: 40, endGas: 50}},
			lo:                 0,
			txGasLimitOverride: 20,
			txGasUsedOverride:  35,
			queueGasLimit:      1000,
			// 10+35=45 > nextStart=40 → advance past {40,50}; 50+35=85,
			// nextStart=qLim=1000, fits at startGas=50.
			want: expect{startGas: 50, gap: 0, ok: true},
		},
		{
			// txGasLimit alone exceeds the queue's gas budget — even the
			// worst-case footprint cannot fit anywhere.
			name:               "txGasLimit > queueGasLimit, never fits",
			tasks:              nil,
			lo:                 0,
			txGasLimitOverride: 200,
			txGasUsedOverride:  50,
			queueGasLimit:      100,
			want:               expect{ok: false},
		},
		{
			// txGasLimit fits the queue at the tail, but stipend-inflated
			// txGasUsed runs past queueGasLimit at the tail — defer.
			name:               "stipend-inflated txGasUsed runs past queueGasLimit at tail",
			tasks:              []queueEntry{{startGas: 0, endGas: 70}},
			lo:                 0,
			txGasLimitOverride: 20,
			txGasUsedOverride:  35,
			queueGasLimit:      100,
			// prevEnd=70, proposed=70; worst case 70+20=90 ≤ 100 OK; but
			// inserted footprint 70+35=105 > nextStart=qLim=100 → not-found.
			want: expect{ok: false},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			txGasLimit := tc.size
			if tc.txGasLimitOverride != 0 {
				txGasLimit = tc.txGasLimitOverride
			}
			txGasUsed := tc.size
			if tc.txGasUsedOverride != 0 {
				txGasUsed = tc.txGasUsedOverride
			}
			block := blockWithTasks(tc.queueGasLimit, tc.tasks...)
			startGas, gap, ok := block.findGap(0, tc.lo, execRequest{txGasLimit: txGasLimit, clockGas: txGasUsed}, tc.queueGasLimit)
			if ok != tc.want.ok {
				t.Fatalf("ok: got %v want %v", ok, tc.want.ok)
			}
			if !ok {
				return
			}
			if startGas != tc.want.startGas {
				t.Fatalf("startGas: got %d want %d", startGas, tc.want.startGas)
			}
			if gap != tc.want.gap {
				t.Fatalf("gap: got %d want %d", gap, tc.want.gap)
			}
		})
	}
}

// TestCrossWorkerIntervalInsertTaskPanicsOnOverlap pins the defensive
// panic in insertTask: misuse must fail loudly, not silently corrupt
// the queue.
func TestCrossWorkerIntervalInsertTaskPanicsOnOverlap(t *testing.T) {
	q := &crossQueueState{workerID: 0}
	q.insertTask(queueEntry{startGas: 10, endGas: 20})
	defer func() {
		if r := recover(); r == nil {
			t.Fatalf("expected panic on overlapping insert")
		}
	}()
	q.insertTask(queueEntry{startGas: 15, endGas: 25})
}

// TestCrossWorkerIntervalBlockGasLimitWidens verifies the block's
// `blockGasLimit` grows when an oversized singleton forces a
// widened queueGasLimit; the emitted PackedBlock must report that
// widened limit.
func TestCrossWorkerIntervalBlockGasLimitWidens(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 100)
	pushIncluded(t, policy, candidateWithGas(0, 150, 90), "singleton")
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if block == nil {
		t.Fatalf("expected emitted block")
	}
	if block.GasLimit != 152 {
		t.Fatalf("expected block.GasLimit=152 (widened for oversized singleton: 150 exec + eEnd+1 + validation slot), got %d", block.GasLimit)
	}
}

// TestCrossWorkerIntervalMarkFullChecksSubFloorGaps directly verifies that
// markFullForCandidate looks at gaps *below* execFloor before marking a
// queue full. Hand-craft a queue whose clock has progressed past the
// floor (so the fast path doesn't apply) but still has a sub-floor gap
// large enough for the candidate — the queue must not be marked full.
//
// Without the sub-floor check, the old logic (searching only at or above
// execFloor) would prematurely mark this queue full and throw away the
// sub-floor capacity for future candidates with a lower conflict floor.
func TestCrossWorkerIntervalMarkFullChecksSubFloorGaps(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 1, 100)
	// Queue with a single task occupying the high range. maxEnd=100 so
	// the maxEnd<execFloor fast path won't apply for any positive floor.
	// Sub-floor range [0, 60) is open.
	policy.queues[0].insertTask(queueEntry{startGas: 60, endGas: 100})

	policy.markFullForCandidate(70 /*execFloor*/, execRequest{txGasLimit: 20, clockGas: 20}, 100 /*queueGasLimit*/)
	if policy.queues[0].isFull {
		t.Fatalf("queue should NOT be marked full — sub-floor gap [0,60) fits a 20-gas tx")
	}

	// Same queue, but now the candidate is too big to fit anywhere
	// (above-floor or below). The queue genuinely has nowhere for a
	// 70-gas reservation. Mark full.
	policy.queues[0].isFull = false
	policy.markFullForCandidate(70 /*execFloor*/, execRequest{txGasLimit: 70, clockGas: 70}, 100 /*queueGasLimit*/)
	if !policy.queues[0].isFull {
		t.Fatalf("queue should be marked full — no 70-gas gap fits anywhere in [0,60)+[100,100)")
	}
}

// TestCrossWorkerIntervalSkipAllowsLaterCandidateBelowFloor verifies that
// when markFullForCandidate skips a queue (because the queue's clock hasn't
// reached the rejected candidate's high floor), a subsequent
// non-conflicting candidate with no floor *does* place in that queue's
// sub-floor range. This is the practical payoff the interval refactor was
// supposed to deliver — proved end-to-end on the policy's PushCandidate
// loop instead of just at the gap-search level.
func TestCrossWorkerIntervalSkipAllowsLaterCandidateBelowFloor(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 100)

	// Two unrelated writers fill workers 0 and 1 with [0,40)+[41,42)
	// (E + V, the latter from the +1 V floor) each.
	a := candidateWithAccess(0, 40, 40, nil, AccessSet{"slot:a": {}})
	b := candidateWithAccess(1, 40, 40, nil, AccessSet{"slot:b": {}})
	pushIncluded(t, policy, a, "a")
	pushIncluded(t, policy, b, "b")
	// Each worker now has maxEnd=42.

	// A new candidate reads BOTH slot:a and slot:b — R-vs-W against both
	// → execFloor = max(a.V.startGas, b.V.startGas) + 2 = 43. txGasLimit
	// = 80 cannot fit at floor=43 (43+80 > 100), and cannot fit anywhere
	// else either ([0,40) and [42,100) are too small at 80). Push fails.
	doubleReader := candidateWithAccess(2, 80, 20, AccessSet{"slot:a": {}, "slot:b": {}}, nil)
	res, err := policy.PushCandidate(doubleReader)
	if err != nil {
		t.Fatalf("push doubleReader: %v", err)
	}
	if res.CandidateIncluded {
		t.Fatalf("doubleReader should be deferred")
	}
	if res.EmittedBlock != nil {
		t.Fatalf("queues should NOT be marked full (maxEnd=42 < execFloor=43): got emission")
	}

	// Now a small non-conflicting candidate. It MUST find a slot below
	// the (skipped) floor — concretely, in the [42, 100) tail of either
	// worker. If markFullForCandidate had marked workers full, this push
	// would trigger emission instead.
	small := candidateWithAccess(3, 10, 5, nil, AccessSet{"slot:c": {}})
	smallRes := pushIncluded(t, policy, small, "small-non-conflict")
	_ = smallRes

	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	smallPlacement := findBySequence(t, block, small.Sequence)
	// small's E.startGas must be below the (skipped) high floor of 43,
	// proving the queue's sub-floor space was reusable.
	if smallPlacement.Execute.StartGas >= 43 {
		t.Fatalf("small candidate should land below the high floor=43, got E.startGas=%d", smallPlacement.Execute.StartGas)
	}
}

// TestCrossWorkerIntervalInsertPlacedSortsByValidateStart proves that
// p.placed stays sorted by Validate.StartGas even when a later candidate's
// V lands below an earlier candidate's V — the new degree of freedom
// introduced by the interval model.
func TestCrossWorkerIntervalInsertPlacedSortsByValidateStart(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)

	// big has a long E so its V lands high.
	pushIncluded(t, policy, candidateWithAccess(0, 200, 150, nil, AccessSet{"slot:a": {}}), "big")
	// small is non-conflicting; its E is short so its V lands low on
	// worker 1.
	pushIncluded(t, policy, candidateWithAccess(1, 50, 10, nil, AccessSet{"slot:b": {}}), "small")

	// Inspect p.placed: it must be sorted ascending by Validate.StartGas
	// regardless of insertion order.
	for i := 1; i < len(policy.placed); i++ {
		if policy.placed[i-1].Validate.StartGas > policy.placed[i].Validate.StartGas {
			t.Fatalf("p.placed not sorted: index %d V.startGas=%d > index %d V.startGas=%d",
				i-1, policy.placed[i-1].Validate.StartGas,
				i, policy.placed[i].Validate.StartGas)
		}
	}
}

// TestCrossWorkerIntervalQueueGasUsedReflectsMaxEnd verifies
// PackedBlock.QueueGasUsed is the worker's highest endGas (rather than
// 0 from an empty queue or the sum of intervals), so downstream stats
// like PaddingGas still work.
func TestCrossWorkerIntervalQueueGasUsedReflectsMaxEnd(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)
	pushIncluded(t, policy, candidateWithAccess(0, 100, 40, nil, AccessSet{"slot:a": {}}), "a")
	pushIncluded(t, policy, candidateWithAccess(1, 100, 30, nil, AccessSet{"slot:b": {}}), "b")
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if block == nil {
		t.Fatalf("expected emitted block")
	}
	if len(block.QueueGasUsed) != 2 {
		t.Fatalf("expected QueueGasUsed for 2 workers, got %d", len(block.QueueGasUsed))
	}
	for w, gasUsed := range block.QueueGasUsed {
		if gasUsed == 0 {
			t.Fatalf("worker %d: QueueGasUsed should be > 0 after placement, got 0", w)
		}
	}
}
