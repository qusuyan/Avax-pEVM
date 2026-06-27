package repack

import "testing"

// rawCandidate builds a candidate that reads readKeys and writes writeKeys, so
// tests can shape RAW conflicts against the current block precisely.
func rawCandidate(sequence, gasLimit, gasUsed uint64, readKeys, writeKeys []string) Candidate {
	var read, write AccessSet
	if len(readKeys) > 0 {
		read = make(AccessSet, len(readKeys))
		for _, k := range readKeys {
			read[k] = struct{}{}
		}
	}
	if len(writeKeys) > 0 {
		write = make(AccessSet, len(writeKeys))
		for _, k := range writeKeys {
			write[k] = struct{}{}
		}
	}
	return candidateWithAccess(sequence, gasLimit, gasUsed, read, write)
}

func mustVeryBad(t *testing.T, gasLimit uint64) *VeryBadPolicy {
	t.Helper()
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: gasLimit})
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	return policy
}

func TestVeryBadPolicyIncludesFirstTxWithNoConflict(t *testing.T) {
	policy := mustVeryBad(t, 1_000)
	// A wholly independent first tx (no reads, no writes) is still admitted: the
	// empty block has no possible conflict.
	result, err := policy.PushCandidate(rawCandidate(0, 100, 50, nil, nil))
	if err != nil {
		t.Fatalf("push first: %v", err)
	}
	if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected first tx included without emission, got %+v", result)
	}
}

func TestVeryBadPolicyDefersCleanTxAndIncludesConflictingTx(t *testing.T) {
	policy := mustVeryBad(t, 1_000)

	// First tx writes slot:x.
	if result, err := policy.PushCandidate(rawCandidate(0, 100, 50, nil, []string{"slot:x"})); err != nil {
		t.Fatalf("push first: %v", err)
	} else if !result.CandidateIncluded {
		t.Fatalf("expected first tx included, got %+v", result)
	}

	// A RAW-clean candidate (reads/writes a disjoint key) is deferred on first pass.
	clean := rawCandidate(1, 100, 50, []string{"slot:y"}, []string{"slot:y"})
	if result, err := policy.PushCandidate(clean); err != nil {
		t.Fatalf("push clean: %v", err)
	} else if result.EmittedBlock != nil || result.CandidateIncluded {
		t.Fatalf("expected RAW-clean tx deferred, got %+v", result)
	}

	// A candidate that reads slot:x (RAW conflict with the first tx) is included.
	conflicting := rawCandidate(2, 100, 50, []string{"slot:x"}, nil)
	if result, err := policy.PushCandidate(conflicting); err != nil {
		t.Fatalf("push conflicting: %v", err)
	} else if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected RAW-conflicting tx included, got %+v", result)
	}
}

func TestVeryBadPolicyRetryIncludesCleanTxThatPushDefers(t *testing.T) {
	policy := mustVeryBad(t, 1_000)

	if _, err := policy.PushCandidate(rawCandidate(0, 100, 50, nil, []string{"slot:x"})); err != nil {
		t.Fatalf("push first: %v", err)
	}

	clean := rawCandidate(1, 100, 50, []string{"slot:y"}, []string{"slot:y"})
	// First pass defers it.
	if result, err := policy.PushCandidate(clean); err != nil {
		t.Fatalf("push clean: %v", err)
	} else if result.CandidateIncluded {
		t.Fatalf("expected first-pass defer, got %+v", result)
	}
	// Retry includes it even though it is still RAW-clean.
	if result, err := policy.RetryPushCandidate(clean); err != nil {
		t.Fatalf("retry clean: %v", err)
	} else if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected retry to include RAW-clean tx, got %+v", result)
	}
}

// TestVeryBadPolicyWarmupAdmitsCleanTxnsUntilThreshold pins the warm-up window:
// until the block is filled past veryBadWarmupFillPercent of the budget, RAW-clean
// candidates are admitted blindly (not just the first one); once filled past it, a
// RAW-clean candidate is deferred and only RAW conflicts are admitted. GasLimit
// 1,000,000 -> warm-up gas 50,000; each tx consumes 20,000 gas.
func TestVeryBadPolicyWarmupAdmitsCleanTxnsUntilThreshold(t *testing.T) {
	policy := mustVeryBad(t, 1_000_000) // warm-up gas = 50_000

	// tx0 seeds the block (writes x); usedGas -> 20k.
	if result, err := policy.PushCandidate(rawCandidate(0, 100_000, 20_000, nil, []string{"x"})); err != nil {
		t.Fatalf("push tx0: %v", err)
	} else if !result.CandidateIncluded {
		t.Fatalf("expected tx0 seed included, got %+v", result)
	}

	// tx1 is RAW-clean but admitted blindly during warm-up (usedGas 20k < 50k -> 40k).
	if result, err := policy.PushCandidate(rawCandidate(1, 100_000, 20_000, []string{"y"}, []string{"y"})); err != nil {
		t.Fatalf("push tx1: %v", err)
	} else if !result.CandidateIncluded {
		t.Fatalf("expected RAW-clean tx1 admitted during warm-up, got %+v", result)
	}
	// tx2 is RAW-clean, still admitted during warm-up (usedGas 40k < 50k -> 60k).
	if result, err := policy.PushCandidate(rawCandidate(2, 100_000, 20_000, []string{"z"}, []string{"z"})); err != nil {
		t.Fatalf("push tx2: %v", err)
	} else if !result.CandidateIncluded {
		t.Fatalf("expected RAW-clean tx2 admitted during warm-up, got %+v", result)
	}

	// usedGas is now 60k >= 50k: warm-up is over, so a RAW-clean candidate defers.
	if result, err := policy.PushCandidate(rawCandidate(3, 100_000, 20_000, []string{"late"}, []string{"late"})); err != nil {
		t.Fatalf("push post-warmup clean: %v", err)
	} else if result.CandidateIncluded {
		t.Fatalf("expected RAW-clean tx deferred past warm-up, got %+v", result)
	}
	// A RAW conflict (reads x, written by tx0) is still admitted past warm-up.
	if result, err := policy.PushCandidate(rawCandidate(4, 100_000, 20_000, []string{"x"}, nil)); err != nil {
		t.Fatalf("push conflicting: %v", err)
	} else if !result.CandidateIncluded {
		t.Fatalf("expected RAW-conflicting tx admitted past warm-up, got %+v", result)
	}
}

func TestVeryBadPolicyIgnoresWarAndWawForFirstPassAdmission(t *testing.T) {
	policy := mustVeryBad(t, 1_000)

	// First tx reads slot:r and writes slot:w.
	if _, err := policy.PushCandidate(rawCandidate(0, 100, 50, []string{"slot:r"}, []string{"slot:w"})); err != nil {
		t.Fatalf("push first: %v", err)
	}

	// WAR: candidate writes slot:r (a key the placed tx read). Not a RAW conflict
	// for the candidate, so it is deferred.
	war := rawCandidate(1, 100, 50, nil, []string{"slot:r"})
	if result, err := policy.PushCandidate(war); err != nil {
		t.Fatalf("push war: %v", err)
	} else if result.CandidateIncluded {
		t.Fatalf("expected WAR overlap to be deferred (not a RAW conflict), got %+v", result)
	}

	// WAW: candidate writes slot:w (a key the placed tx wrote). Still not a RAW
	// conflict, so it is deferred.
	waw := rawCandidate(2, 100, 50, nil, []string{"slot:w"})
	if result, err := policy.PushCandidate(waw); err != nil {
		t.Fatalf("push waw: %v", err)
	} else if result.CandidateIncluded {
		t.Fatalf("expected WAW overlap to be deferred (not a RAW conflict), got %+v", result)
	}

	// Sanity: a candidate that READS slot:w is a genuine RAW conflict and admits.
	raw := rawCandidate(3, 100, 50, []string{"slot:w"}, nil)
	if result, err := policy.PushCandidate(raw); err != nil {
		t.Fatalf("push raw: %v", err)
	} else if !result.CandidateIncluded {
		t.Fatalf("expected RAW (read of a written key) to be included, got %+v", result)
	}
}

func TestVeryBadPolicyOversizedSingletonMatchesSequentialFill(t *testing.T) {
	policy := mustVeryBad(t, 100)

	// First tx fills part of the block.
	if _, err := policy.PushCandidate(rawCandidate(0, 40, 30, nil, []string{"slot:x"})); err != nil {
		t.Fatalf("push first: %v", err)
	}

	// An oversized candidate (gas > limit) that conflicts does not fit the
	// non-empty block, so the policy emits the current block and defers it.
	oversized := rawCandidate(1, 150, 90, []string{"slot:x"}, nil)
	result, err := policy.PushCandidate(oversized)
	if err != nil {
		t.Fatalf("push oversized: %v", err)
	}
	if result.EmittedBlock == nil || result.CandidateIncluded {
		t.Fatalf("expected oversized tx to flush the block and defer, got %+v", result)
	}
	if result.EmittedBlock.GasLimit != 100 || len(result.EmittedBlock.Txs) != 1 {
		t.Fatalf("unexpected flushed block: limit %d, txs %d", result.EmittedBlock.GasLimit, len(result.EmittedBlock.Txs))
	}

	// Retried into the now-empty block, it is admitted and widens the block limit
	// to tx.Gas(), exactly like sequential_fill.
	result, err = policy.RetryPushCandidate(oversized)
	if err != nil {
		t.Fatalf("retry oversized: %v", err)
	}
	if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected oversized tx admitted into fresh widened block, got %+v", result)
	}
	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if out == nil || out.GasLimit != 150 || len(out.Txs) != 1 {
		t.Fatalf("expected widened singleton block (limit 150, 1 tx), got %+v", out)
	}
}

func TestVeryBadPolicyTracksRawChainMetrics(t *testing.T) {
	policy := mustVeryBad(t, 10_000)

	// Build a serial RAW chain: each tx reads the key the previous one wrote.
	// Distinct per-tx ExecNanos let the time-weighted chain be pinned independently
	// of the depth and gas chains.
	chain := []Candidate{
		rawCandidate(0, 100, 50, nil, []string{"k0"}),
		rawCandidate(1, 100, 50, []string{"k0"}, []string{"k1"}),
		rawCandidate(2, 100, 50, []string{"k1"}, []string{"k2"}),
	}
	chain[0].Metadata.ExecNanos = 10
	chain[1].Metadata.ExecNanos = 20
	chain[2].Metadata.ExecNanos = 30
	for _, cand := range chain {
		if result, err := policy.PushCandidate(cand); err != nil {
			t.Fatalf("push %d: %v", cand.Sequence, err)
		} else if !result.CandidateIncluded {
			t.Fatalf("expected RAW-chained tx %d included, got %+v", cand.Sequence, result)
		}
	}
	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	// Fully serial chain of 3: longest RAW chain is 3, IBP is 1.0.
	if out.LongestChain != 3 {
		t.Fatalf("expected longest RAW chain 3, got %d", out.LongestChain)
	}
	if ibp := out.IntraBlockParallelism(); ibp != 1.0 {
		t.Fatalf("expected IBP 1.0 for a serial chain, got %v", ibp)
	}
	if out.LongestGasChain != 150 {
		t.Fatalf("expected longest gas chain 150 (3 x 50), got %d", out.LongestGasChain)
	}
	if out.LongestTimeChain != 60 {
		t.Fatalf("expected longest time chain 60 (10+20+30), got %d", out.LongestTimeChain)
	}
}

// TestExistingPoliciesDoNotImplementPendingFiller is the central regression
// guard: every new builder branch is gated on PendingBeforeEmitFiller, so a
// policy that does not implement it cannot be affected by this change. Only
// very_bad opts in.
func TestExistingPoliciesDoNotImplementPendingFiller(t *testing.T) {
	constraints := Constraints{Workers: 2, GasLimit: 1_000_000, LookaheadBatches: 1}
	// Enumerate EVERY registered policy from the registry's own sources of truth —
	// basePolicyNames plus all tunableConfigs keys (which share
	// *CrossWorkerTunablePolicy). Adding a base policy to basePolicyNames (next to
	// the NewPolicyByName switch) or a tunable to tunableConfigs is therefore
	// covered automatically; very_bad must be the only filler.
	var allNames []string
	allNames = append(allNames, basePolicyNames...)
	for name := range tunableConfigs {
		allNames = append(allNames, name)
	}

	sawVeryBad := false
	for _, name := range allNames {
		policy, err := NewPolicyByName(name, constraints)
		if err != nil {
			t.Fatalf("construct %q: %v", name, err)
		}
		_, isFiller := policy.(PendingBeforeEmitFiller)
		if name == "very_bad" {
			sawVeryBad = true
			if !isFiller {
				t.Fatalf("very_bad must implement PendingBeforeEmitFiller")
			}
			if policy.NumWorkers() != 1 {
				t.Fatalf("expected very_bad to be single-lane, got %d workers", policy.NumWorkers())
			}
			continue
		}
		if isFiller {
			t.Fatalf("policy %q must not implement PendingBeforeEmitFiller", name)
		}
	}
	if !sawVeryBad {
		t.Fatalf("expected very_bad in the registered policy set; basePolicyNames=%v", basePolicyNames)
	}
}
