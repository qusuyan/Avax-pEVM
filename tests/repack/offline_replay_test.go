package repack

import "testing"

// buildSyntheticCapture creates a small, conflict-free candidate stream split
// across two source blocks. With independent read/write sets every candidate
// can be placed, so the cross-worker policy should pack them densely.
func buildSyntheticCapture(numBlocks, txsPerBlock int, gasPerTx uint64) []CaptureEvent {
	var events []CaptureEvent
	var seq uint64
	for b := 0; b < numBlocks; b++ {
		height := uint64(1000 + b)
		events = append(events, CaptureEvent{Batch: &BatchHeader{
			Height:    height,
			SourceTxs: txsPerBlock,
			SourceGas: gasPerTx * uint64(txsPerBlock),
		}})
		for i := 0; i < txsPerBlock; i++ {
			// Disjoint per-candidate access keys → no conflicts.
			events = append(events, CaptureEvent{Candidate: &CandidateRecord{
				Sequence:     seq,
				BatchID:      height,
				GasLimit:     gasPerTx,
				SchedulerGas: gasPerTx,
				ReceiptGas:   gasPerTx,
				SenderHash:   seq + 1, // distinct sender per candidate (guard inert)
				ReadKeys:     []uint64{seq*2 + 1},
				WriteKeys:    []uint64{seq*2 + 2},
			}})
			seq++
		}
	}
	return events
}

func TestReplayCaptureCrossWorkerPacksConflictFreeStream(t *testing.T) {
	// A saturating, conflict-free stream: 6000 small txs spread over capacity
	// large enough that the workload — not the policy — is never the binding
	// constraint. This isolates the structural V-placement effect.
	events := buildSyntheticCapture(10, 600, 50_000)
	run := func(name string) Summary {
		constraints, err := NormalizeConstraints(Constraints{Workers: 4, GasLimit: 20_000_000, LookaheadBatches: 1000})
		if err != nil {
			t.Fatalf("constraints: %v", err)
		}
		policy, err := NewPolicyByName(name, constraints)
		if err != nil {
			t.Fatalf("policy %s: %v", name, err)
		}
		summary, err := ReplayCapture(events, policy, constraints, 1000)
		if err != nil {
			t.Fatalf("replay %s: %v", name, err)
		}
		if summary.PackedTxCount != 6000 {
			t.Fatalf("%s: expected all 6000 candidates packed, got %d", name, summary.PackedTxCount)
		}
		return summary
	}

	// The tunable baseline must reproduce the production cross-worker policy
	// exactly, validating the offline harness.
	base := run("cross_worker_conflict")
	tunBase := run("cw_baseline")
	if base.AveragePackedUtilization != tunBase.AveragePackedUtilization {
		t.Fatalf("tunable baseline diverged from production: %.6f vs %.6f",
			tunBase.AveragePackedUtilization, base.AveragePackedUtilization)
	}

	// The baseline's cross-worker validation scatter caps utilization well below
	// the workload ceiling even with zero conflicts; same-worker validation
	// placement removes the fragmentation and lifts it substantially.
	vlocal := run("cw_vlocalpref")
	t.Logf("baseline util=%.4f vlocalpref util=%.4f", base.AveragePackedUtilization, vlocal.AveragePackedUtilization)
	if base.AveragePackedUtilization > 0.7 {
		t.Fatalf("expected baseline to be fragmentation-capped (<0.7), got %.4f", base.AveragePackedUtilization)
	}
	if vlocal.AveragePackedUtilization < base.AveragePackedUtilization+0.2 {
		t.Fatalf("expected same-worker validation to lift utilization by >=0.20, base=%.4f vlocal=%.4f",
			base.AveragePackedUtilization, vlocal.AveragePackedUtilization)
	}
}

func TestCaptureRoundTrip(t *testing.T) {
	events := buildSyntheticCapture(2, 5, 50_000)
	path := t.TempDir() + "/capture.gob"
	w, err := NewCaptureWriter(path)
	if err != nil {
		t.Fatalf("writer: %v", err)
	}
	for _, ev := range events {
		if ev.Batch != nil {
			if err := w.WriteBatchHeader(ev.Batch.Height, ev.Batch.SourceTxs, ev.Batch.SourceGas); err != nil {
				t.Fatalf("write batch: %v", err)
			}
		} else {
			// Round-trip through the record encoder directly.
			if err := w.enc.Encode(CaptureEvent{Candidate: ev.Candidate}); err != nil {
				t.Fatalf("write candidate: %v", err)
			}
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	got, err := ReadCaptureStream(path)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(got) != len(events) {
		t.Fatalf("round-trip event count mismatch: got %d want %d", len(got), len(events))
	}
}
