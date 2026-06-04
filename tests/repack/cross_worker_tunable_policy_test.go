package repack

import (
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

func tunCand(seq, gas uint64, read, write AccessSet) Candidate {
	return Candidate{
		Tx:       types.NewTransaction(seq, common.Address{}, nil, gas, nil, nil),
		Metadata: TxMetadata{GasUsed: gas, ReadSet: read, WriteSet: write},
		Sequence: seq,
	}
}

// TestProbeDeferralRecordsTaintAcrossAllPaths guards the correctness invariant
// that every deferral under the emit-trigger probe records into the taint set,
// so a later conflicting candidate can never be committed ahead of a deferred
// one. It exercises the oversized-singleton (Knob C2) deferral path, which used
// to return "not included" without recording — letting a conflicting successor
// invert source order.
func TestProbeDeferralRecordsTaintAcrossAllPaths(t *testing.T) {
	c, err := NormalizeConstraints(Constraints{Workers: 1, GasLimit: 1_000_000, LookaheadBatches: 1000})
	if err != nil {
		t.Fatalf("constraints: %v", err)
	}
	cfg := CrossWorkerTunableConfig{
		PolicyName:              "t",
		Exec:                    ExecMinGap,
		Val:                     ValSameWorkerPreferred,
		MarkFullProbeGas:        21_000,
		DeferOversizedSingleton: true,
		ProbeTaint:              ProbeTaintConflict,
	}
	p, err := NewCrossWorkerTunablePolicy(c, cfg)
	if err != nil {
		t.Fatalf("policy: %v", err)
	}

	// A normal tx so the block is non-empty (C2 only defers then).
	if r, _ := p.PushCandidate(tunCand(0, 100_000, nil, AccessSet{"k0": {}})); !r.CandidateIncluded {
		t.Fatalf("tx0 should be included")
	}

	// An oversized singleton (gas > per-worker limit) writing key K → C2 defers it.
	const K = "kBig"
	if r, _ := p.PushCandidate(tunCand(1, 2_000_000, nil, AccessSet{K: {}})); r.CandidateIncluded {
		t.Fatalf("oversized tx1 should be deferred")
	}
	if _, ok := p.deferredWrite[K]; !ok {
		t.Fatalf("oversized deferral was not recorded into the probe taint set")
	}

	// A later candidate that reads K conflicts with the deferred oversized tx and
	// must also defer rather than commit ahead of it.
	if r, _ := p.PushCandidate(tunCand(2, 50_000, AccessSet{K: {}}, nil)); r.CandidateIncluded {
		t.Fatalf("candidate conflicting with the deferred oversized tx should also defer")
	}
}
