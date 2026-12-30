package repack

import (
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

func TestSequentialFillPolicyIncludesFittingTxsWithoutEmitting(t *testing.T) {
	policy, err := NewSequentialFillPolicy(Constraints{
		GasLimit: 100,
	})
	if err != nil {
		t.Fatalf("new sequential policy: %v", err)
	}

	pushes := []Candidate{
		candidateWithGas(0, 30, 20),
		candidateWithGas(1, 30, 25),
		candidateWithGas(2, 30, 15),
	}
	for _, cand := range pushes {
		result, err := policy.PushCandidate(cand)
		if err != nil {
			t.Fatalf("push sequence %d: %v", cand.Sequence, err)
		}
		if result.EmittedBlock != nil {
			t.Fatalf("expected no emission while txs still fit, got %+v at sequence %d", result.EmittedBlock, cand.Sequence)
		}
		if !result.CandidateIncluded {
			t.Fatalf("expected sequence %d to be included", cand.Sequence)
		}
	}

	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit current: %v", err)
	}
	if out == nil {
		t.Fatalf("expected force emit to return the accumulated block, got nil")
	}
	if out.GasLimit != 100 {
		t.Fatalf("expected force-emitted block gas limit 100, got %d", out.GasLimit)
	}
	if len(out.Txs) != len(pushes) {
		t.Fatalf("expected force-emitted block to contain %d txs, got %d", len(pushes), len(out.Txs))
	}
	for i, packedTx := range out.Txs {
		if packedTx.Candidate.Sequence != pushes[i].Sequence {
			t.Fatalf("expected position %d to hold sequence %d, got %d", i, pushes[i].Sequence, packedTx.Candidate.Sequence)
		}
	}
}

func TestSequentialFillPolicyStartsOversizedTxInFreshCurrentBlock(t *testing.T) {
	policy, err := NewSequentialFillPolicy(Constraints{
		GasLimit: 100,
	})
	if err != nil {
		t.Fatalf("new sequential policy: %v", err)
	}

	first := candidateWithGas(0, 40, 30)
	result, err := policy.PushCandidate(first)
	if err != nil {
		t.Fatalf("push first: %v", err)
	}
	if result.EmittedBlock != nil {
		t.Fatalf("expected no emitted block, got %+v", result.EmittedBlock)
	}
	if result.CandidateIncluded != true {
		t.Fatalf("expected first tx to be included, got CandidateIncluded=%v", result.CandidateIncluded)
	}

	oversized := candidateWithGas(1, 150, 90)
	result, err = policy.PushCandidate(oversized)
	if err != nil {
		t.Fatalf("push oversized: %v", err)
	}
	if result.EmittedBlock == nil {
		t.Fatalf("expected emitted block, got nil")
	}
	if result.CandidateIncluded != false {
		t.Fatalf("expected oversized tx to be deferred after flush, got CandidateIncluded=%v", result.CandidateIncluded)
	}
	if result.EmittedBlock.GasLimit != 100 {
		t.Fatalf("expected flushed block gas limit 100, got %d", result.EmittedBlock.GasLimit)
	}
	if len(result.EmittedBlock.Txs) != 1 || result.EmittedBlock.Txs[0].Candidate.Sequence != first.Sequence {
		t.Fatalf("unexpected flushed block contents: %+v", result.EmittedBlock.Txs)
	}

	result, err = policy.PushCandidate(oversized)
	if err != nil {
		t.Fatalf("retry oversized: %v", err)
	}
	if result.EmittedBlock != nil {
		t.Fatalf("expected oversized current block to start without emitting, got %+v", result.EmittedBlock)
	}
	if result.CandidateIncluded != true {
		t.Fatalf("expected oversized tx to be included on retry, got CandidateIncluded=%v", result.CandidateIncluded)
	}

	final := candidateWithGas(2, 50, 25)
	result, err = policy.PushCandidate(final)
	if err != nil {
		t.Fatalf("push final: %v", err)
	}
	if result.EmittedBlock != nil {
		t.Fatalf("expected enlarged current block to keep final tx without flushing, got %+v", result.EmittedBlock)
	}
	if result.CandidateIncluded != true {
		t.Fatalf("expected final tx to be included, got CandidateIncluded=%v", result.CandidateIncluded)
	}

	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit current: %v", err)
	}
	if out == nil {
		t.Fatalf("expected final flush block, got nil")
	}
	if out.GasLimit != 150 {
		t.Fatalf("expected final block gas limit 150, got %d", out.GasLimit)
	}
	if len(out.Txs) != 2 {
		t.Fatalf("expected final block to contain oversized and final txs, got %d txs", len(out.Txs))
	}
	if out.Txs[0].Candidate.Sequence != oversized.Sequence || out.Txs[1].Candidate.Sequence != final.Sequence {
		t.Fatalf("unexpected final block contents: %+v", out.Txs)
	}
}

func TestConflictAwarePolicyOversizedTxCanFitWithFillerInCurrentBlock(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{
		Workers:          2,
		GasLimit:         100,
		LookaheadBatches: 1,
	})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	filler := candidateWithGas(0, 60, 40)
	result, err := policy.PushCandidate(filler)
	if err != nil {
		t.Fatalf("push filler: %v", err)
	}
	if result.EmittedBlock != nil {
		t.Fatalf("expected no emitted block after filler push, got %+v", result.EmittedBlock)
	}
	if result.CandidateIncluded != true {
		t.Fatalf("expected filler to be included, got CandidateIncluded=%v", result.CandidateIncluded)
	}

	oversized := candidateWithGas(1, 150, 90)
	result, err = policy.PushCandidate(oversized)
	if err != nil {
		t.Fatalf("push oversized: %v", err)
	}
	if result.EmittedBlock != nil {
		t.Fatalf("expected no emitted block after oversized push, got %+v", result.EmittedBlock)
	}
	if result.CandidateIncluded != true {
		t.Fatalf("expected oversized tx to be included in an empty queue, got CandidateIncluded=%v", result.CandidateIncluded)
	}

	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("end transaction batch 1: %v", err)
	}
	if out == nil {
		t.Fatalf("expected one emitted block, got nil")
	}
	// 150 (tx.Gas()) + 1 (eEnd->validateFloor bump) + validationGasPerTx (the
	// singleton's V slot), matching the cross_worker widening — without the full
	// headroom the V slot would not fit above an execution ending near tx.Gas().
	if out.GasLimit != 152 {
		t.Fatalf("expected first block gas limit 152, got %d", out.GasLimit)
	}
	if len(out.Txs) != 2 {
		t.Fatalf("expected first block to contain filler and oversized tx, got %d txs", len(out.Txs))
	}
	if out.Txs[0].Candidate.Sequence != filler.Sequence || out.Txs[1].Candidate.Sequence != oversized.Sequence {
		t.Fatalf("unexpected first block contents: %+v", out.Txs)
	}
}

func TestConflictAwarePolicySpreadsIndependentTxsAcrossWorkers(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{
		Workers:          2,
		GasLimit:         100,
		LookaheadBatches: 1,
	})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	first := candidateWithAccess(0, 40, 30, nil, AccessSet{"write:a": {}})
	second := candidateWithAccess(1, 50, 20, nil, AccessSet{"write:b": {}})

	result, err := policy.PushCandidate(first)
	if err != nil {
		t.Fatalf("push first: %v", err)
	}
	if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected first independent tx to be included without emission, got %+v", result)
	}

	result, err = policy.PushCandidate(second)
	if err != nil {
		t.Fatalf("push second: %v", err)
	}
	if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected second independent tx to be included without emission, got %+v", result)
	}

	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("end transaction batch: %v", err)
	}
	if out == nil {
		t.Fatalf("expected emitted block, got nil")
	}
	if len(out.Txs) != 2 {
		t.Fatalf("expected 2 txs in emitted block, got %d", len(out.Txs))
	}
	if out.Txs[0].Execute.WorkerID == out.Txs[1].Execute.WorkerID {
		t.Fatalf("expected independent txs to land on different workers, got placements %+v", out.Txs)
	}
	if len(out.QueueGasUsed) != 2 {
		t.Fatalf("expected queue gas accounting for 2 workers, got %d", len(out.QueueGasUsed))
	}
	// Each watermark now includes the tx's V slot plus a trailing 1-gas gap:
	// E ends at gasUsed, V is [gasUsed+1, gasUsed+2), watermark = gasUsed+3.
	if out.QueueGasUsed[0] != 33 || out.QueueGasUsed[1] != 23 {
		t.Fatalf("unexpected queue gas usage: %+v", out.QueueGasUsed)
	}
}

func TestConflictAwarePolicyReadAfterWriteStaysOnSameWorker(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{
		Workers:          2,
		GasLimit:         100,
		LookaheadBatches: 1,
	})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	first := candidateWithAccess(0, 40, 30, nil, AccessSet{"slot:x": {}})
	second := candidateWithAccess(1, 40, 20, AccessSet{"slot:x": {}}, nil)

	result, err := policy.PushCandidate(first)
	if err != nil {
		t.Fatalf("push first: %v", err)
	}
	if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected first tx to be included without emission, got %+v", result)
	}

	result, err = policy.PushCandidate(second)
	if err != nil {
		t.Fatalf("push second: %v", err)
	}
	if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected second tx to be included without emission, got %+v", result)
	}

	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("end transaction batch: %v", err)
	}
	if out == nil {
		t.Fatalf("expected emitted block, got nil")
	}
	if len(out.Txs) != 2 {
		t.Fatalf("expected 2 txs in emitted block, got %d", len(out.Txs))
	}
	if out.Txs[0].Execute.WorkerID != out.Txs[1].Execute.WorkerID {
		t.Fatalf("expected conflicting txs to share a worker, got placements %+v", out.Txs)
	}
	// R-vs-W gate: the reader's E must clear the writer's V commit version,
	// i.e. reader.E.StartGas == writer.V.StartGas + 2.
	if out.Txs[1].Execute.StartGas != out.Txs[0].Validate.StartGas+2 {
		t.Fatalf("expected reader E to start at writer V.StartGas+2, got placements %+v", out.Txs)
	}
}

// With schedule emission the policy detects the full conflict triple, so a
// W-vs-W collision is now gated (not parallelised): the second writer funnels
// onto the first writer's worker and its V is positioned strictly past the
// first writer's V in packed order.
func TestConflictAwarePolicyWriteWriteFunnelsOntoOneWorker(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{
		Workers:          2,
		GasLimit:         100,
		LookaheadBatches: 1,
	})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	first := candidateWithAccess(0, 40, 30, nil, AccessSet{"slot:x": {}})
	second := candidateWithAccess(1, 40, 20, nil, AccessSet{"slot:x": {}})

	if result, err := policy.PushCandidate(first); err != nil {
		t.Fatalf("push first: %v", err)
	} else if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected first tx to be included without emission, got %+v", result)
	}
	if result, err := policy.PushCandidate(second); err != nil {
		t.Fatalf("push second: %v", err)
	} else if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected second tx to be included without emission, got %+v", result)
	}

	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit current: %v", err)
	}
	if out.Txs[0].Execute.WorkerID != out.Txs[1].Execute.WorkerID {
		t.Fatalf("expected write-write txs to funnel onto one worker, got placements %+v", out.Txs)
	}
	// out.Txs is sorted by V position, so Txs[0] is the earlier writer.
	if !(out.Txs[1].Validate.StartGas > out.Txs[0].Validate.StartGas) {
		t.Fatalf("expected later writer V to be gated past earlier writer V, got placements %+v", out.Txs)
	}
}

// W-vs-R is likewise gated now: a writer of a slot a prior tx read funnels onto
// that reader's worker with its V positioned past the reader's V.
func TestConflictAwarePolicyWriteAfterReadFunnelsOntoOneWorker(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{
		Workers:          2,
		GasLimit:         100,
		LookaheadBatches: 1,
	})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	first := candidateWithAccess(0, 40, 30, AccessSet{"slot:x": {}}, nil)
	second := candidateWithAccess(1, 40, 20, nil, AccessSet{"slot:x": {}})

	if result, err := policy.PushCandidate(first); err != nil {
		t.Fatalf("push first: %v", err)
	} else if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected first tx to be included without emission, got %+v", result)
	}
	if result, err := policy.PushCandidate(second); err != nil {
		t.Fatalf("push second: %v", err)
	} else if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected second tx to be included without emission, got %+v", result)
	}

	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit current: %v", err)
	}
	if out.Txs[0].Execute.WorkerID != out.Txs[1].Execute.WorkerID {
		t.Fatalf("expected write-after-read txs to funnel onto one worker, got placements %+v", out.Txs)
	}
	if !(out.Txs[1].Validate.StartGas > out.Txs[0].Validate.StartGas) {
		t.Fatalf("expected writer V to be gated past reader V, got placements %+v", out.Txs)
	}
}

func TestConflictAwarePolicyEmitsWhenAllQueuesAreFull(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{
		Workers:          2,
		GasLimit:         100,
		LookaheadBatches: 2,
	})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	first := candidateWithAccess(0, 90, 60, nil, AccessSet{"slot:a": {}})
	second := candidateWithAccess(1, 90, 60, nil, AccessSet{"slot:b": {}})

	result, err := policy.PushCandidate(first)
	if err != nil {
		t.Fatalf("push first: %v", err)
	}
	if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected first tx to be included without emission, got %+v", result)
	}

	result, err = policy.PushCandidate(second)
	if err != nil {
		t.Fatalf("push second: %v", err)
	}
	if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected second tx to be included without emission, got %+v", result)
	}

	third := candidateWithGas(2, 50, 20)
	result, err = policy.PushCandidate(third)
	if err != nil {
		t.Fatalf("push third: %v", err)
	}
	if result.EmittedBlock == nil {
		t.Fatalf("expected saturated queues to emit current block")
	}
	if result.CandidateIncluded {
		t.Fatalf("expected third tx to be deferred after emission")
	}
	if len(result.EmittedBlock.Txs) != 2 {
		t.Fatalf("expected emitted block to contain the first two txs, got %d", len(result.EmittedBlock.Txs))
	}
	if result.EmittedBlock.Txs[0].Candidate.Sequence != first.Sequence || result.EmittedBlock.Txs[1].Candidate.Sequence != second.Sequence {
		t.Fatalf("unexpected emitted block contents: %+v", result.EmittedBlock.Txs)
	}
}

func TestConflictAwarePolicyConflictDoesNotEmitIfQueueNotFull(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{
		Workers:          2,
		GasLimit:         100,
		LookaheadBatches: 2,
	})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	first := candidateWithAccess(0, 70, 40, nil, AccessSet{"slot:x": {}})
	second := candidateWithAccess(1, 70, 20, AccessSet{"slot:x": {}}, nil)

	result, err := policy.PushCandidate(first)
	if err != nil {
		t.Fatalf("push first: %v", err)
	}
	if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected first tx to be included without emission, got %+v", result)
	}

	result, err = policy.PushCandidate(second)
	if err != nil {
		t.Fatalf("push second: %v", err)
	}
	if result.EmittedBlock != nil {
		t.Fatalf("expected no emission when conflicting queue is not full, got %+v", result.EmittedBlock)
	}
	if result.CandidateIncluded {
		t.Fatalf("expected conflicting tx to be deferred")
	}
}

func candidateWithGas(sequence uint64, gasLimit uint64, gasUsed uint64) Candidate {
	return candidateWithAccess(sequence, gasLimit, gasUsed, nil, nil)
}

func candidateWithAccess(sequence uint64, gasLimit uint64, gasUsed uint64, readSet AccessSet, writeSet AccessSet) Candidate {
	to := common.HexToAddress("0x1")
	tx := types.NewTransaction(sequence, to, nil, gasLimit, nil, nil)
	return Candidate{
		Tx:       tx,
		Metadata: TxMetadata{GasUsed: gasUsed, ReadSet: readSet, WriteSet: writeSet},
		Sequence: sequence,
	}
}

// TestExistingPoliciesDoNotImplementPendingFiller is the central regression
// guard: every filler branch in the builder is gated on
// PendingBeforeEmitFiller, so a policy that does not implement it cannot be
// affected by those branches. No registered policy opts in.
func TestExistingPoliciesDoNotImplementPendingFiller(t *testing.T) {
	constraints := Constraints{Workers: 2, GasLimit: 1_000_000, LookaheadBatches: 1}
	// Enumerate EVERY registered policy from the registry's own sources of truth —
	// basePolicyNames plus all tunableConfigs keys (which share
	// *CrossWorkerTunablePolicy). Adding a base policy to basePolicyNames (next to
	// the NewPolicyByName switch) or a tunable to tunableConfigs is therefore
	// covered automatically.
	var allNames []string
	allNames = append(allNames, basePolicyNames...)
	for name := range tunableConfigs {
		allNames = append(allNames, name)
	}

	for _, name := range allNames {
		policy, err := NewPolicyByName(name, constraints)
		if err != nil {
			t.Fatalf("construct %q: %v", name, err)
		}
		if _, isFiller := policy.(PendingBeforeEmitFiller); isFiller {
			t.Fatalf("policy %q must not implement PendingBeforeEmitFiller", name)
		}
	}
}
