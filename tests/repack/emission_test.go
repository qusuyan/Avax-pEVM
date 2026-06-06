package repack

import (
	"testing"

	"github.com/ava-labs/libevm/common"
)

// TestPerBatchEmissionForceEmitsPerBatchAndDropsTTL drives perBatchEmission through
// three windows: each boundary force-emits one block, and a permanently-deferred
// transaction is evicted exactly at its TTL boundary (arrival batch + ttl), firing
// onDrop once.
func TestPerBatchEmissionForceEmitsPerBatchAndDropsTTL(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferAlways[0] = true // seq 0 never fits → ages in pending until TTL
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 1)
	builder.emission = newPerBatchEmission(2) // ttl = 2 batches
	var dropped []common.Address
	builder.onDrop = func(s common.Address, _ uint64) { dropped = append(dropped, s) }

	// Window 0 (batch 0): seq 0 arrives and is permanently deferred.
	if out, err := builder.ProcessTx(newTestTx(0), 0, 0); err != nil || len(out) != 0 {
		t.Fatalf("w0 process: out=%d err=%v", len(out), err)
	}
	if out, err := builder.EndTxnBatch(0); err != nil || len(out) != 0 {
		// current is empty (seq0 deferred) → no block; ttl not reached → no drop.
		t.Fatalf("w0 endBatch: out=%d err=%v", len(out), err)
	}
	if builder.pending.len() != 1 {
		t.Fatalf("w0 pending = %d, want 1 (seq0 aging)", builder.pending.len())
	}

	// Window 1 (batch 1): seq 1 arrives and is included; boundary emits one block.
	if _, err := builder.ProcessTx(newTestTx(1), 1, 1); err != nil {
		t.Fatalf("w1 process: %v", err)
	}
	out, err := builder.EndTxnBatch(1)
	if err != nil {
		t.Fatalf("w1 endBatch: %v", err)
	}
	if len(out) != 1 || out[0].Block.Transactions().Len() != 1 {
		t.Fatalf("w1 want one block of 1 tx, got %d blocks", len(out))
	}
	if len(dropped) != 0 {
		t.Fatalf("w1 unexpected drop: %v", dropped)
	}
	if builder.pending.len() != 1 {
		t.Fatalf("w1 pending = %d, want 1 (seq0 still aging)", builder.pending.len())
	}

	// Window 2 (batch 2): seq 2 included; at the boundary seq0 (batch 0) hits TTL.
	if _, err := builder.ProcessTx(newTestTx(2), 2, 2); err != nil {
		t.Fatalf("w2 process: %v", err)
	}
	out, err = builder.EndTxnBatch(2)
	if err != nil {
		t.Fatalf("w2 endBatch: %v", err)
	}
	if len(out) != 1 || out[0].Block.Transactions().Len() != 1 {
		t.Fatalf("w2 want one block of 1 tx, got %d blocks", len(out))
	}
	if len(dropped) != 1 {
		t.Fatalf("w2 want seq0 dropped once, got %d drops", len(dropped))
	}
	if builder.pending.len() != 0 {
		t.Fatalf("w2 pending = %d, want 0 after TTL drop", builder.pending.len())
	}
}

// TestPerBatchEmissionServiceCapDefersAfterMidWindowEmit verifies the one-block-
// per-window cap: once the policy emits mid-window, later same-window arrivals are
// not offered to the policy at all — they defer straight to pending — and the next
// boundary replays the survivors into a fresh block.
func TestPerBatchEmissionServiceCapDefersAfterMidWindowEmit(t *testing.T) {
	policy := newScriptedPolicy()
	policy.emitOnSeq[1] = true // seq 1 triggers a mid-window flush of [seq0]
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 1)
	builder.emission = newPerBatchEmission(5)

	// seq 0 included into the current block.
	if _, err := builder.ProcessTx(newTestTx(0), 0, 0); err != nil {
		t.Fatalf("seq0 process: %v", err)
	}
	// seq 1 triggers the policy emit (block = [seq0]); seq1 itself defers.
	out, err := builder.ProcessTx(newTestTx(1), 0, 1)
	if err != nil {
		t.Fatalf("seq1 process: %v", err)
	}
	if len(out) != 1 || out[0].Block.Transactions().Len() != 1 {
		t.Fatalf("seq1 want one mid-window block of 1 tx, got %d blocks", len(out))
	}
	if builder.pending.len() != 1 {
		t.Fatalf("after mid-window emit pending = %d, want 1 (deferred trigger seq1)", builder.pending.len())
	}

	// seq 2 arrives in the same window after the cap closed it: it must not reach
	// the policy, and must land in pending.
	pushesBefore := len(policy.pushCalls)
	if o, err := builder.ProcessTx(newTestTx(2), 0, 2); err != nil || len(o) != 0 {
		t.Fatalf("seq2 process: out=%d err=%v", len(o), err)
	}
	if len(policy.pushCalls) != pushesBefore {
		t.Fatalf("seq2 was offered to the policy despite the window cap (pushCalls grew)")
	}
	if builder.pending.len() != 2 {
		t.Fatalf("pending = %d, want 2 (seq1 + cap-deferred seq2)", builder.pending.len())
	}

	// Boundary: no force-emit (window already emitted), TTL not reached, survivors
	// (seq1, seq2) replay into the fresh window's open block.
	if _, err := builder.EndTxnBatch(0); err != nil {
		t.Fatalf("endBatch: %v", err)
	}
	if builder.pending.len() != 0 {
		t.Fatalf("pending = %d after boundary replay, want 0 (survivors placed)", builder.pending.len())
	}
}

// TestPerBatchEmissionCapsBoundaryReplayToOneBlock is the key service-rate test:
// under heavy backlog, a boundary emits at most one block (the per-slot cap),
// draining the backlog one block per boundary rather than all at once. Without the
// cap, the boundary replay would emit several blocks and the backlog (hence TTL
// drops) would vanish.
func TestPerBatchEmissionCapsBoundaryReplayToOneBlock(t *testing.T) {
	policy := newScriptedPolicy()
	policy.flushEvery = 2 // policy block holds 2 txns, then emits
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 1)
	builder.emission = newPerBatchEmission(100) // large TTL: isolate the cap, no drops

	// Window 0: feed 7 includable txns. seq0,1 fill+emit block A mid-window; the
	// service cap then defers seq2..6 to pending.
	var w0 []*EmittedBlock
	for seq := uint64(0); seq < 7; seq++ {
		out, err := builder.ProcessTx(newTestTx(seq), 0, seq)
		if err != nil {
			t.Fatalf("w0 seq %d: %v", seq, err)
		}
		w0 = append(w0, out...)
	}
	if len(w0) != 1 {
		t.Fatalf("window 0 mid-stream emits = %d, want 1 (cap closes window after first fill)", len(w0))
	}
	if builder.pending.len() != 5 {
		t.Fatalf("pending after w0 = %d, want 5 (seq2..6 deferred)", builder.pending.len())
	}

	// Boundary 0: backlog of 5 could fill 2+ blocks, but the cap emits exactly one.
	out, err := builder.EndTxnBatch(0)
	if err != nil {
		t.Fatalf("endBatch 0: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("boundary 0 emitted %d blocks, want exactly 1 (replay cap)", len(out))
	}
	if builder.pending.len() != 3 {
		t.Fatalf("pending after boundary 0 = %d, want 3 (one block drained)", builder.pending.len())
	}

	// Boundary 1 (no new arrivals): the window was already consumed by boundary 0's
	// replay, so no force-emit happens (policy.forceEmit stays 0) — the next block
	// again comes from a single capped replay.
	out, err = builder.EndTxnBatch(1)
	if err != nil {
		t.Fatalf("endBatch 1: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("boundary 1 emitted %d blocks, want exactly 1", len(out))
	}
	if builder.pending.len() != 1 {
		t.Fatalf("pending after boundary 1 = %d, want 1", builder.pending.len())
	}
	if policy.forceEmit != 0 {
		t.Fatalf("force-emit count = %d, want 0 (every window's block came from a policy fill / capped replay)", policy.forceEmit)
	}
}

// TestPerBatchEmissionStaggeredTTL pins the cutoff = batchID - ttl mapping with two
// permanently-deferred senders arriving in different batches: each is dropped at
// exactly arrival_batch + ttl, not a batch early or late.
func TestPerBatchEmissionStaggeredTTL(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferAlways[0] = true
	policy.deferAlways[1] = true
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 1)
	builder.emission = newPerBatchEmission(2) // ttl = 2

	var dropped []common.Address
	builder.onDrop = func(s common.Address, _ uint64) { dropped = append(dropped, s) }

	if _, err := builder.ProcessTx(newTestTx(0), 0, 0); err != nil { // arrives batch 0
		t.Fatalf("seq0: %v", err)
	}
	if _, err := builder.EndTxnBatch(0); err != nil {
		t.Fatalf("endBatch 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 1, 1); err != nil { // arrives batch 1
		t.Fatalf("seq1: %v", err)
	}
	if _, err := builder.EndTxnBatch(1); err != nil {
		t.Fatalf("endBatch 1: %v", err)
	}
	if len(dropped) != 0 {
		t.Fatalf("no drops through batch 1, got %v", dropped)
	}
	if builder.pending.len() != 2 {
		t.Fatalf("pending after batch 1 = %d, want 2", builder.pending.len())
	}

	// Batch 2 boundary: cutoff = 0 → seq0 (batch 0) drops; seq1 (batch 1) survives.
	if _, err := builder.EndTxnBatch(2); err != nil {
		t.Fatalf("endBatch 2: %v", err)
	}
	if len(dropped) != 1 {
		t.Fatalf("batch 2: want exactly seq0 dropped, got %d", len(dropped))
	}
	if builder.pending.len() != 1 {
		t.Fatalf("batch 2 pending = %d, want 1 (seq1 not yet expired)", builder.pending.len())
	}

	// Batch 3 boundary: cutoff = 1 → seq1 (batch 1) drops.
	if _, err := builder.EndTxnBatch(3); err != nil {
		t.Fatalf("endBatch 3: %v", err)
	}
	if len(dropped) != 2 {
		t.Fatalf("batch 3: want seq1 dropped too, got %d", len(dropped))
	}
	if builder.pending.len() != 0 {
		t.Fatalf("batch 3 pending = %d, want 0", builder.pending.len())
	}
}

// TestPerBatchEmissionTTLZeroDropsUnincludedAtArrivalBoundary documents the ttl=0
// edge: a transaction not included in its own window is evicted at that window's
// boundary (and the cutoff arithmetic does not underflow).
func TestPerBatchEmissionTTLZeroDropsUnincludedAtArrivalBoundary(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferAlways[0] = true
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 1)
	builder.emission = newPerBatchEmission(0) // ttl = 0

	dropped := 0
	builder.onDrop = func(common.Address, uint64) { dropped++ }

	if _, err := builder.ProcessTx(newTestTx(0), 0, 0); err != nil {
		t.Fatalf("seq0: %v", err)
	}
	if builder.pending.len() != 1 {
		t.Fatalf("pre-boundary pending = %d, want 1", builder.pending.len())
	}
	if _, err := builder.EndTxnBatch(0); err != nil {
		t.Fatalf("endBatch 0: %v", err)
	}
	if dropped != 1 {
		t.Fatalf("ttl=0: want immediate drop at arrival boundary, got %d", dropped)
	}
	if builder.pending.len() != 0 {
		t.Fatalf("pending = %d, want 0", builder.pending.len())
	}
}

// TestPerBatchEmissionNoDropForIncludedSender guards the reset-on-drop hazard: a
// sender included into a block before its TTL must never fire onDrop (which would
// wrongly rewind a live generated sender's nonce in the microbench).
func TestPerBatchEmissionNoDropForIncludedSender(t *testing.T) {
	policy := newScriptedPolicy()
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 1)
	builder.emission = newPerBatchEmission(1)

	dropped := 0
	builder.onDrop = func(common.Address, uint64) { dropped++ }

	if _, err := builder.ProcessTx(newTestTx(0), 0, 0); err != nil {
		t.Fatalf("seq0: %v", err)
	}
	out, err := builder.EndTxnBatch(0) // seq0 emitted here, never ages
	if err != nil {
		t.Fatalf("endBatch 0: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("boundary 0 want one block, got %d", len(out))
	}
	// Advance several boundaries past arrival + ttl with nothing pending.
	for b := uint64(1); b <= 3; b++ {
		if _, err := builder.EndTxnBatch(b); err != nil {
			t.Fatalf("endBatch %d: %v", b, err)
		}
	}
	if dropped != 0 {
		t.Fatalf("an included sender must never trigger onDrop, got %d", dropped)
	}
	if builder.pending.len() != 0 {
		t.Fatalf("pending = %d, want 0", builder.pending.len())
	}
}

// TestPerBatchEmissionSuffixDropEndToEnd drives the sender-suffix invariant through
// the real ProcessTx → enqueue → endBatch → dropOlderThan flow (not just the
// pendingQueue unit): a same-sender chain whose head never fits is evicted whole at
// TTL, with onDrop fired exactly once for that sender.
func TestPerBatchEmissionSuffixDropEndToEnd(t *testing.T) {
	chainSender := common.HexToAddress("0xaa")
	policy := newScriptedPolicy()
	policy.deferAlways[0] = true // head (nonce 0) never fits → whole chain stuck
	assembler := &fakeAssembler{senderBySeq: map[uint64]common.Address{
		0: chainSender,
		1: chainSender, // same sender → seq1 waits behind seq0 (nonce order)
	}}
	builder := NewTxnBatchBuilder(policy, assembler, 1)
	builder.emission = newPerBatchEmission(2)

	var dropped []common.Address
	builder.onDrop = func(s common.Address, _ uint64) { dropped = append(dropped, s) }

	// Both arrive in batch 0; seq1 is held behind seq0 and never offered to policy.
	if _, err := builder.ProcessTx(newTestTx(0), 0, 0); err != nil {
		t.Fatalf("seq0: %v", err)
	}
	pushesBefore := len(policy.pushCalls)
	if _, err := builder.ProcessTx(newTestTx(1), 0, 1); err != nil {
		t.Fatalf("seq1: %v", err)
	}
	if len(policy.pushCalls) != pushesBefore {
		t.Fatalf("seq1 (same sender as pending seq0) was offered to the policy; pushCalls grew")
	}
	if builder.pending.len() != 2 {
		t.Fatalf("pending = %d, want 2 (same-sender chain)", builder.pending.len())
	}

	if _, err := builder.EndTxnBatch(0); err != nil {
		t.Fatalf("endBatch 0: %v", err)
	}
	if _, err := builder.EndTxnBatch(1); err != nil {
		t.Fatalf("endBatch 1: %v", err)
	}
	if len(dropped) != 0 {
		t.Fatalf("no drops before TTL, got %v", dropped)
	}

	// Batch 2 boundary: cutoff 0 evicts the whole 0xaa chain in one shot.
	if _, err := builder.EndTxnBatch(2); err != nil {
		t.Fatalf("endBatch 2: %v", err)
	}
	if len(dropped) != 1 || dropped[0] != chainSender {
		t.Fatalf("want exactly one onDrop for %v, got %v", chainSender, dropped)
	}
	if builder.pending.len() != 0 {
		t.Fatalf("pending = %d, want 0 after suffix drop", builder.pending.len())
	}
}

// TestPerBatchEmissionFinishFlushesRemaining is a smoke test for the (microbench-
// unused) finish path: it flushes the open current block like the lookahead drain.
func TestPerBatchEmissionFinishFlushesRemaining(t *testing.T) {
	policy := newScriptedPolicy()
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 1)
	builder.emission = newPerBatchEmission(5)

	if _, err := builder.ProcessTx(newTestTx(0), 0, 0); err != nil { // included, left open
		t.Fatalf("seq0: %v", err)
	}
	out, err := builder.Finish()
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	if len(out) != 1 || out[0].Block.Transactions().Len() != 1 {
		t.Fatalf("finish want one flushed block of 1 tx, got %d block(s)", len(out))
	}
}
