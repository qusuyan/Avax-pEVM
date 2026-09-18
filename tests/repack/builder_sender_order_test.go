package repack

import (
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

// senderAssembler is a fakeAssembler whose ObserveCandidate stamps a sender
// resolved from the tx, so the builder's per-sender ordering guard can be
// exercised without an EVM.
type senderAssembler struct {
	fakeAssembler
	senderOf func(tx *types.Transaction) common.Address
}

func (a *senderAssembler) ObserveCandidate(tx *types.Transaction, batchID uint64, sequence uint64) (Candidate, error) {
	c, err := a.fakeAssembler.ObserveCandidate(tx, batchID, sequence)
	if err != nil {
		return c, err
	}
	c.Sender = a.senderOf(tx)
	return c, nil
}

// TestEnforceSenderOrderHoldsLaterSameSenderBehindPending verifies that once a
// sender has a transaction deferred to the pending queue, a later transaction
// from the same sender is held back (never offered to the policy) until the
// earlier one is placed — while a different sender's transaction is unaffected.
func TestEnforceSenderOrderHoldsLaterSameSenderBehindPending(t *testing.T) {
	senderX := common.HexToAddress("0xabc")
	senderY := common.HexToAddress("0xdef")
	// seq 0 and seq 2 are sender X; seq 1 is sender Y.
	senderOf := func(tx *types.Transaction) common.Address {
		if tx.Nonce() == 1 {
			return senderY
		}
		return senderX
	}

	policy := newScriptedPolicy()
	policy.deferAlways[0] = true // sender X's first tx never places -> stays the ready (pending) X tx
	assembler := &senderAssembler{senderOf: senderOf}
	builder := newTestTxnBatchBuilder(policy, assembler, 8)

	for _, seq := range []uint64{0, 1, 2} {
		if _, err := builder.ProcessTx(newTestTx(seq), 1, int(seq)); err != nil {
			t.Fatalf("process seq %d: %v", seq, err)
		}
	}

	// seq 2 (sender X) must be held behind seq 0 (sender X): it goes straight to
	// the blocked pool and is never offered to the policy.
	if policy.seen[2] != 0 {
		t.Fatalf("expected later same-sender tx (seq 2) to be withheld from policy, but it was pushed %d time(s)", policy.seen[2])
	}
	// seq 1 (sender Y) is unrelated and should have been offered to the policy.
	if policy.seen[1] == 0 {
		t.Fatalf("expected different-sender tx (seq 1) to be offered to the policy")
	}
	// seq 0 is sender X's ready tx; seq 2 waits in the blocked pool behind it.
	if len(builder.pending.ready) != 1 || builder.pending.ready[0].sequence != 0 {
		t.Fatalf("expected only seq 0 ready in the pending queue, got %+v", builder.pending.ready)
	}
	if waiting := builder.pending.blocked[senderX]; len(waiting) != 1 || waiting[0].sequence != 2 {
		t.Fatalf("expected seq 2 waiting in blocked[X], got %+v", waiting)
	}
}

// TestEnforceSenderOrderEmittedBlocksKeepNonceOrder drives a small stream where
// reordering is possible and asserts every emitted block keeps each sender's
// sequences (the nonce-order proxy) monotetonic.
func TestEnforceSenderOrderEmittedBlocksKeepNonceOrder(t *testing.T) {
	// Two senders, interleaved; cw_fillsender with a tiny per-worker budget so
	// blocks fill and defer aggressively. EnforceSenderOrder must keep each
	// sender's sequences in order within every emitted block.
	var events []CaptureEvent
	events = append(events, CaptureEvent{Batch: &BatchHeader{Height: 1, SourceTxs: 40}})
	for i := 0; i < 40; i++ {
		sender := uint64(i % 3) // 3 senders, each with multiple txns
		events = append(events, CaptureEvent{Candidate: &CandidateRecord{
			Sequence:     uint64(i),
			BatchID:      1,
			GasLimit:     300_000,
			SchedulerGas: 300_000,
			ReceiptGas:   300_000,
			SenderHash:   sender + 1,
			ReadKeys:     []uint64{uint64(i)*2 + 1},
			WriteKeys:    []uint64{uint64(i)*2 + 2},
		}})
	}
	c, _ := NormalizeConstraints(Constraints{Workers: 2, GasLimit: 1_000_000, LookaheadBatches: 1000})
	p, _ := NewPolicyByName("cw_fillsender", c)
	// Default replay options: the per-sender ordering guard is on, so every
	// emitted block keeps each sender's sequences (the nonce-order proxy)
	// monotonic regardless of how aggressively the policy reorders.
	_, _, viol, err := ReplayCaptureWithOptions(events, p, c, 1, ReplayOptions{})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if viol != 0 {
		t.Fatalf("expected zero per-sender nonce-order violations by default, got %d", viol)
	}
}
