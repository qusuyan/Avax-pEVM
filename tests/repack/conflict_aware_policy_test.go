package repack

import "testing"

// vPos packs a (gas, workerID) pair into the executor's total order, matching
// the packed comparison the deterministic executor uses for V positions.
func vPos(gas uint64, workerID int) uint64 {
	return gas<<16 | uint64(workerID)
}

func TestConflictAwarePolicyEmitsValidScheduleShape(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{Workers: 2, GasLimit: 1000, LookaheadBatches: 1})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	// A mix of all three conflict directions against slot:x, plus an
	// independent slot:y writer.
	cands := []Candidate{
		candidateWithAccess(0, 100, 60, nil, AccessSet{"slot:x": {}}), // write x
		candidateWithAccess(1, 100, 10, nil, AccessSet{"slot:y": {}}), // write y (independent)
		candidateWithAccess(2, 100, 20, AccessSet{"slot:x": {}}, nil), // read x  (R-vs-W)
		candidateWithAccess(3, 100, 15, nil, AccessSet{"slot:x": {}}), // write x (W-vs-W, W-vs-R)
	}
	for _, c := range cands {
		result, err := policy.PushCandidate(c)
		if err != nil {
			t.Fatalf("push %d: %v", c.Sequence, err)
		}
		if result.EmittedBlock != nil || !result.CandidateIncluded {
			t.Fatalf("expected %d included without emission, got %+v", c.Sequence, result)
		}
	}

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

	var prevVPos, prevCommitPos uint64
	for i, slot := range schedule.Txs {
		exec := block.Txs[i].Execute
		val := block.Txs[i].Validate
		if slot.Execute.Gas != exec.StartGas || slot.Execute.WorkerID != exec.WorkerID {
			t.Fatalf("tx %d: schedule.Execute %+v != PackedTx.Execute (gas=%d worker=%d)", i, slot.Execute, exec.StartGas, exec.WorkerID)
		}
		if slot.Validate.Gas != val.StartGas || slot.Validate.WorkerID != val.WorkerID {
			t.Fatalf("tx %d: schedule.Validate %+v != PackedTx.Validate (gas=%d worker=%d)", i, slot.Validate, val.StartGas, val.WorkerID)
		}
		v := vPos(slot.Validate.Gas, slot.Validate.WorkerID)
		e := vPos(slot.Execute.Gas, slot.Execute.WorkerID)
		if !(v > e) {
			t.Fatalf("tx %d: V.Pos %d not greater than E.Pos %d", i, v, e)
		}
		if i > 0 {
			if !(v > prevVPos) {
				t.Fatalf("tx %d: V.Pos %d not strictly greater than prev V.Pos %d", i, v, prevVPos)
			}
			// Rule 3: the previous V's commit completion (gas+1, same worker)
			// must not exceed this V's position.
			if !(prevCommitPos <= v) {
				t.Fatalf("tx %d: prev commit completion %d exceeds V.Pos %d (Rule 3 hazard)", i, prevCommitPos, v)
			}
		}
		prevVPos = v
		prevCommitPos = vPos(slot.Validate.Gas+1, slot.Validate.WorkerID)
	}
}

// TestConflictAwarePolicyRuleThreeBumpAcrossWorkers proves the cross-worker
// Rule 3 resolver fires: two independent candidates land on different workers
// whose validation slots would otherwise collide at the same gas; the second
// one's V is bumped strictly above its natural same-worker floor.
func TestConflictAwarePolicyRuleThreeBumpAcrossWorkers(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{Workers: 2, GasLimit: 1000, LookaheadBatches: 1})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	// Identical gas, independent slots: both want V at eEnd+1 = 31 but on
	// different workers (worker0 then worker1).
	a := candidateWithAccess(0, 100, 30, nil, AccessSet{"slot:a": {}})
	b := candidateWithAccess(1, 100, 30, nil, AccessSet{"slot:b": {}})
	if _, err := policy.PushCandidate(a); err != nil {
		t.Fatalf("push a: %v", err)
	}
	if _, err := policy.PushCandidate(b); err != nil {
		t.Fatalf("push b: %v", err)
	}
	block, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}

	bTx := findBySequence(t, block, 1)
	if bTx.Execute.WorkerID == findBySequence(t, block, 0).Execute.WorkerID {
		t.Fatalf("expected independent txs on different workers, got %+v", block.Txs)
	}
	// b's natural same-worker floor is E.EndGas + 1; the cross-worker resolver
	// must have pushed it strictly higher to clear a's V at the same gas.
	if !(bTx.Validate.StartGas > bTx.Execute.EndGas+1) {
		t.Fatalf("expected b.V to be bumped past its natural floor %d, got V.StartGas=%d", bTx.Execute.EndGas+1, bTx.Validate.StartGas)
	}
}

// TestConflictAwarePolicyDefersWhenValidationDoesNotFit constructs a conflicting
// candidate whose E fits at its floor but whose V (lifted by eEnd+1 and the
// W-vs-* floor) runs past the queue gas limit. Because no queue is saturated at
// the candidate's high floor, it must be deferred — not emitted, not placed.
func TestConflictAwarePolicyDefersWhenValidationDoesNotFit(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{Workers: 2, GasLimit: 100, LookaheadBatches: 1})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	// P writes x, taking worker0 up to V=[91,92), watermark 92.
	p := candidateWithAccess(0, 90, 90, nil, AccessSet{"slot:x": {}})
	if result, err := policy.PushCandidate(p); err != nil {
		t.Fatalf("push p: %v", err)
	} else if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected p included, got %+v", result)
	}

	// Q reads+writes x (forced onto worker0). execFloor = 93, eStart = 93,
	// eEnd = 99, validateFloor folds to eEnd+1 = 100, so vEnd = 101 > 100.
	// E fits (93+5 = 98 <= 100) but V does not.
	q := candidateWithAccess(1, 5, 6, AccessSet{"slot:x": {}}, AccessSet{"slot:x": {}})
	result, err := policy.PushCandidate(q)
	if err != nil {
		t.Fatalf("push q: %v", err)
	}
	if result.EmittedBlock != nil {
		t.Fatalf("expected no emission (worker1 not saturated at q's floor), got %+v", result.EmittedBlock)
	}
	if result.CandidateIncluded {
		t.Fatalf("expected q deferred because its V does not fit")
	}

	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	if len(out.Txs) != 1 || out.Txs[0].Candidate.Sequence != 0 {
		t.Fatalf("expected only p placed (q deferred), got %+v", out.Txs)
	}
}

// TestConflictAwarePolicyFitChecksWorstCaseNotInstalledFootprint is the
// regression for the two-footprint fix (b34d46725): the fit check must reserve
// the worst-case txGasLimit, even when the smaller installed txGasUsed would
// fit; and on success the watermark advances by txGasUsed, not txGasLimit.
func TestConflictAwarePolicyFitChecksWorstCaseNotInstalledFootprint(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{Workers: 1, GasLimit: 100, LookaheadBatches: 1})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	// P fills worker0 to watermark 52 (E[0,50), V[51,52)).
	p := candidateWithGas(0, 50, 50)
	if result, err := policy.PushCandidate(p); err != nil {
		t.Fatalf("push p: %v", err)
	} else if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected p included, got %+v", result)
	}

	// Q's installed footprint (txGasUsed=10) would fit at 52 (52+10=62 <= 100),
	// but its worst-case txGasLimit=50 does not (52+50=102 > 100). The single
	// worker is therefore saturated and the block is emitted with only P.
	q := candidateWithGas(1, 50, 10)
	result, err := policy.PushCandidate(q)
	if err != nil {
		t.Fatalf("push q: %v", err)
	}
	if result.EmittedBlock == nil {
		t.Fatalf("expected emission once the only worker can't host q's worst case")
	}
	if result.CandidateIncluded {
		t.Fatalf("expected q deferred (rejected on worst-case txGasLimit)")
	}
	if len(result.EmittedBlock.Txs) != 1 || result.EmittedBlock.Txs[0].Candidate.Sequence != 0 {
		t.Fatalf("expected emitted block to hold only p, got %+v", result.EmittedBlock.Txs)
	}

	// Re-push q against the fresh block: it is placed, and the watermark
	// advances by txGasUsed (10), not txGasLimit (50): E[0,10), V[11,12).
	if result, err := policy.PushCandidate(q); err != nil {
		t.Fatalf("re-push q: %v", err)
	} else if result.EmittedBlock != nil || !result.CandidateIncluded {
		t.Fatalf("expected q included on fresh block, got %+v", result)
	}
	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	qTx := findBySequence(t, out, 1)
	if qTx.Execute.EndGas != 10 {
		t.Fatalf("expected q.E.EndGas to advance by txGasUsed=10, got %d", qTx.Execute.EndGas)
	}
	// Watermark = eEnd(10) + 1 idle + 1-gas V + 1 trailing gap = 13.
	if out.QueueGasUsed[0] != 13 {
		t.Fatalf("expected watermark 13 (eEnd 10 + idle + V + gap), got %d", out.QueueGasUsed[0])
	}
}

// TestConflictAwarePolicyMultiQueueConflictPicksBusiestQueue exercises the
// load-bearing invariant: when a candidate conflicts with transactions on more
// than one queue, it is placed on the *busiest* conflicting queue (highest
// gasUsed), and its execution still clears every conflicting predecessor's
// validation — including the one on the other, less-busy queue.
//
// Layout (3 workers, large gas limit so nothing is forced to emit):
//   - a writes slot:a, gasUsed 20  -> worker 0, V=[21,22), watermark 23
//   - b writes slot:b, gasUsed 50  -> worker 1, V=[51,52), watermark 53
//   - c reads slot:a AND slot:b    -> conflicts with worker 0 and worker 1
//
// The busiest conflicting queue is worker 1 (watermark 53 > 23), which also has
// the *higher* worker ID — so landing there proves selection is by gasUsed, not
// by lowest-ID or first-match. c.E starts at 53, clearing both a.V+2 (=23) and
// b.V+2 (=53).
func TestConflictAwarePolicyMultiQueueConflictPicksBusiestQueue(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{Workers: 3, GasLimit: 1000, LookaheadBatches: 1})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}

	a := candidateWithAccess(0, 100, 20, nil, AccessSet{"slot:a": {}})
	b := candidateWithAccess(1, 100, 50, nil, AccessSet{"slot:b": {}})
	c := candidateWithAccess(2, 100, 10, AccessSet{"slot:a": {}, "slot:b": {}}, nil)
	for _, cand := range []Candidate{a, b, c} {
		result, err := policy.PushCandidate(cand)
		if err != nil {
			t.Fatalf("push %d: %v", cand.Sequence, err)
		}
		if result.EmittedBlock != nil || !result.CandidateIncluded {
			t.Fatalf("expected %d included without emission, got %+v", cand.Sequence, result)
		}
	}

	out, _, err := policy.ForceEmitCurrent()
	if err != nil {
		t.Fatalf("force emit: %v", err)
	}
	aTx := findBySequence(t, out, 0)
	bTx := findBySequence(t, out, 1)
	cTx := findBySequence(t, out, 2)

	if aTx.Execute.WorkerID == bTx.Execute.WorkerID {
		t.Fatalf("expected a and b on different workers, got %+v", out.Txs)
	}
	// c must land on b's worker (the busiest conflicting queue), not a's.
	if cTx.Execute.WorkerID != bTx.Execute.WorkerID {
		t.Fatalf("expected c on the busiest conflicting queue (worker %d), got worker %d", bTx.Execute.WorkerID, cTx.Execute.WorkerID)
	}
	// c.E must clear BOTH conflicting predecessors' commit versions, including
	// the one on the queue c did NOT land on.
	if cTx.Execute.StartGas < aTx.Validate.StartGas+2 {
		t.Fatalf("c.E %d does not clear a.V+2 = %d (cross-queue conflict)", cTx.Execute.StartGas, aTx.Validate.StartGas+2)
	}
	if cTx.Execute.StartGas < bTx.Validate.StartGas+2 {
		t.Fatalf("c.E %d does not clear b.V+2 = %d", cTx.Execute.StartGas, bTx.Validate.StartGas+2)
	}
}

// TestConflictAwarePolicyErrorsWhenStipendInflatedTxFitsNowhere mirrors the
// cross_worker stipend guard: a candidate whose installed footprint
// (txGasUsed) exceeds the queue limit even though its worst-case txGasLimit
// fits cannot be placed on an empty queue, so the policy errors rather than
// silently dropping it.
func TestConflictAwarePolicyErrorsWhenStipendInflatedTxFitsNowhere(t *testing.T) {
	policy, err := NewConflictAwarePolicy(Constraints{Workers: 1, GasLimit: 100, LookaheadBatches: 1})
	if err != nil {
		t.Fatalf("new conflict-aware policy: %v", err)
	}
	// txGasLimit=20 (fits: 0+20 <= 100), txGasUsed=150 (does not: vEnd=152 > 100),
	// and no widening because 20 < 100.
	cand := candidateWithGas(0, 20, 150)
	if _, err := policy.PushCandidate(cand); err == nil {
		t.Fatalf("expected error when a stipend-inflated candidate fits nowhere, got success")
	}
}
