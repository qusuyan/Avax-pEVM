package repack

import "testing"

// buildSyntheticCapture creates a small, conflict-free candidate stream split
// across numBlocks source blocks, with independent read/write sets per
// candidate.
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
