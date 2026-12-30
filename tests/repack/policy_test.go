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
