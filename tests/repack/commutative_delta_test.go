package repack

import "testing"

// Corner-case correctness tests for the commutative balance-delta conflict model
// (TxMetadata.CommWriteSet). The relaxation is narrow: a commutative balance
// delta does NOT WAW-conflict with another commutative delta to the same key —
// nothing else changes. These tests pin down every other interaction so a future
// edit can't silently widen the relaxation.
//
// Safety note (executor side, not exercised here): DeltaTxnState.GetBalance
// rewrites a tx-local Delta into an absolute Set the moment the tx READS that
// balance. So a balance is only ever classified Delta if it was written but
// never read within the tx — i.e. a genuine pure increment (coinbase reward,
// transfer recipients). A transfer SENDER, whose balance is read by CanTransfer,
// is recorded as a Set and stays fully ordered. The policy tests below treat the
// classification as given and verify the gating on top of it.

// candidateComm builds a candidate carrying a commutative balance-delta write set
// in addition to the usual read/write sets.
func candidateComm(seq, gasLimit, gasUsed uint64, read, write, comm AccessSet) Candidate {
	c := candidateWithAccess(seq, gasLimit, gasUsed, read, write)
	c.Metadata.CommWriteSet = comm
	return c
}

// coinbase is the universal commutative-delta key (the reward path).
var coinbase = AccessSet{"object:coinbase:1": {}}

// With pred placed first at gasUsed=40, its V.startGas = E.endGas+1 = 41, so any
// successor the policy treats as conflicting on a shared key is gated to
// pred.V.startGas+2 = 43. A successor that is NOT gated lands its V strictly
// below that floor (the baseline policy's min-gap V placement drops it into the
// gap below pred's V). So "V.startGas == 43" means gated and "V.startGas < 43"
// means free — that is the invariant these tests pin down.
const predGatedFloor = 43

// --- the relaxation itself ---

// TestCommutativeDeltaVsDeltaDoesNotConflict: two pure increments to the same key
// are placed in parallel (cand at its own free V slot, not gated behind pred).
func TestCommutativeDeltaVsDeltaDoesNotConflict(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)
	pred := candidateComm(0, 100, 40, nil, nil, coinbase)
	cand := candidateComm(1, 100, 20, nil, nil, coinbase)
	pushIncluded(t, policy, pred, "pred")
	pushIncluded(t, policy, cand, "cand")
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("emit: %v", err)
	}
	c := findBySequence(t, block, cand.Sequence)
	// Unconstrained: executes from gas 0 (parallel) and its commit is NOT lifted
	// to the conflict floor — a spurious WAW would have forced V.startGas >= 43.
	if c.Execute.StartGas != 0 {
		t.Fatalf("delta-vs-delta must execute in parallel (E.startGas=0), got %d", c.Execute.StartGas)
	}
	if c.Validate.StartGas >= predGatedFloor {
		t.Fatalf("delta-vs-delta must NOT be gated to the conflict floor (V.startGas < %d), got %d", predGatedFloor, c.Validate.StartGas)
	}
	if c.Execute.WorkerID == findBySequence(t, block, pred.Sequence).Execute.WorkerID {
		t.Fatalf("delta-vs-delta should spread across workers, both on %d", c.Execute.WorkerID)
	}
}

// TestConflictAwareCommutativeDeltaSpreadsAcrossWorkers: the conflict_aware queue
// model must not funnel two coinbase-only increments onto one queue.
func TestConflictAwareCommutativeDeltaSpreadsAcrossWorkers(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{Workers: 2, GasLimit: 100, LookaheadBatches: 1})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}
	a := candidateComm(0, 40, 30, AccessSet{"slot:a": {}}, AccessSet{"slot:a": {}}, coinbase)
	b := candidateComm(1, 40, 20, AccessSet{"slot:b": {}}, AccessSet{"slot:b": {}}, coinbase)
	if r, err := policy.PushCandidate(a); err != nil || !r.CandidateIncluded {
		t.Fatalf("push a: %v %+v", err, r)
	}
	if r, err := policy.PushCandidate(b); err != nil || !r.CandidateIncluded {
		t.Fatalf("push b: %v %+v", err, r)
	}
	out, _, err := policy.ForceEmitCurrent()
	if err != nil || out == nil || len(out.Txs) != 2 {
		t.Fatalf("emit: %v %+v", err, out)
	}
	if out.Txs[0].Execute.WorkerID == out.Txs[1].Execute.WorkerID {
		t.Fatalf("expected commutative-delta txs to spread across workers, got %+v", out.Txs)
	}
}

// --- RAW: a reader still depends on every prior writer of the key ---

// TestCommutativeDeltaThenReadGated: read-after-delta is a real RAW dependency;
// the reader's EXECUTION must start above the delta writer's commit.
func TestCommutativeDeltaThenReadGated(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)
	writer := candidateComm(0, 100, 40, nil, nil, coinbase) // increments coinbase
	reader := candidateComm(1, 100, 20, coinbase, nil, nil) // reads coinbase
	pushIncluded(t, policy, writer, "writer")
	pushIncluded(t, policy, reader, "reader")
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("emit: %v", err)
	}
	r := findBySequence(t, block, reader.Sequence)
	if r.Execute.StartGas < predGatedFloor {
		t.Fatalf("reader must start at/after the delta writer's commit floor %d, got E.startGas=%d", predGatedFloor, r.Execute.StartGas)
	}
}

// TestCommutativeMultiWorkerDeltasThenReaderGatedAfterAll: a reader after two
// parallel cross-worker increments must be gated above BOTH of them, not just
// the latest-on-one-worker.
func TestCommutativeMultiWorkerDeltasThenReaderGatedAfterAll(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)
	a := candidateComm(0, 100, 40, nil, nil, coinbase) // V.startGas 41
	b := candidateComm(1, 100, 50, nil, nil, coinbase) // parallel, V.startGas 51
	c := candidateComm(2, 100, 20, coinbase, nil, nil) // reads coinbase
	pushIncluded(t, policy, a, "a")
	pushIncluded(t, policy, b, "b")
	pushIncluded(t, policy, c, "c")
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("emit: %v", err)
	}
	pa := findBySequence(t, block, a.Sequence)
	pb := findBySequence(t, block, b.Sequence)
	pc := findBySequence(t, block, c.Sequence)
	if pc.Execute.StartGas <= pa.Validate.StartGas || pc.Execute.StartGas <= pb.Validate.StartGas {
		t.Fatalf("reader E.startGas=%d must clear both deltas' V.startGas (a=%d b=%d)", pc.Execute.StartGas, pa.Validate.StartGas, pb.Validate.StartGas)
	}
}

// --- WAR: a delta written after a read of the same key must commit after it ---

// TestReadThenCommutativeDeltaGated: pred reads k; a later pure-delta writer of k
// must be gated after pred's validation (so pred's read can't be invalidated).
func TestReadThenCommutativeDeltaGated(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)
	reader := candidateWithAccess(0, 100, 40, coinbase, nil) // reads k
	writer := candidateComm(1, 100, 20, nil, nil, coinbase)  // delta-writes k
	pushIncluded(t, policy, reader, "reader")
	pushIncluded(t, policy, writer, "writer")
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("emit: %v", err)
	}
	w := findBySequence(t, block, writer.Sequence)
	if w.Validate.StartGas != predGatedFloor {
		t.Fatalf("delta-after-read must be gated to V.startGas=%d (WAR), got %d", predGatedFloor, w.Validate.StartGas)
	}
}

// TestReadAndDeltaSameTxThenDeltaGated is the subtle case: a tx that both READS
// and delta-writes k, followed by another delta to k. The second delta must be
// gated behind the first — not via the (commuting) delta edge, but via the WAR
// edge from the first tx's READ. (In practice GetBalance would record the first
// tx's balance as a Set, gating the same way; this asserts the policy is correct
// even on the raw read+delta shape.)
func TestReadAndDeltaSameTxThenDeltaGated(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)
	pred := candidateComm(0, 100, 40, coinbase, nil, coinbase) // reads AND delta-writes k
	cand := candidateComm(1, 100, 20, nil, nil, coinbase)      // delta-writes k
	pushIncluded(t, policy, pred, "pred")
	pushIncluded(t, policy, cand, "cand")
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("emit: %v", err)
	}
	c := findBySequence(t, block, cand.Sequence)
	if c.Validate.StartGas != predGatedFloor {
		t.Fatalf("delta after a read+delta tx must be gated (WAR via the read) to V.startGas=%d, got %d", predGatedFloor, c.Validate.StartGas)
	}
}

// --- WAW with a non-commutative (absolute Set) write: still ordered both ways ---

// TestCommutativeDeltaThenAbsoluteSetGated: an absolute balance Set after a delta
// must commit after the delta (Set is order-sensitive).
func TestCommutativeDeltaThenAbsoluteSetGated(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)
	pred := candidateComm(0, 100, 40, nil, nil, coinbase)  // delta-writes k
	cand := candidateWithAccess(1, 100, 20, nil, coinbase) // absolute-writes k
	pushIncluded(t, policy, pred, "pred")
	pushIncluded(t, policy, cand, "cand")
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("emit: %v", err)
	}
	c := findBySequence(t, block, cand.Sequence)
	if c.Validate.StartGas != predGatedFloor {
		t.Fatalf("absolute-set after delta must be gated to V.startGas=%d (WAW), got %d", predGatedFloor, c.Validate.StartGas)
	}
}

// TestAbsoluteSetThenCommutativeDeltaGated: a delta after an absolute Set must
// commit after the Set (the delta applies on top of the set value).
func TestAbsoluteSetThenCommutativeDeltaGated(t *testing.T) {
	policy := newCrossWorkerPolicy(t, 2, 1000)
	pred := candidateWithAccess(0, 100, 40, nil, coinbase) // absolute-writes k
	cand := candidateComm(1, 100, 20, nil, nil, coinbase)  // delta-writes k
	pushIncluded(t, policy, pred, "pred")
	pushIncluded(t, policy, cand, "cand")
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("emit: %v", err)
	}
	c := findBySequence(t, block, cand.Sequence)
	if c.Validate.StartGas != predGatedFloor {
		t.Fatalf("delta after absolute-set must be gated to V.startGas=%d (WAW), got %d", predGatedFloor, c.Validate.StartGas)
	}
}
