package repack

import (
	"slices"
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
// unused) finish path: it flushes the open current block like the Finish drain.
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

// TestMaxAgeEmissionAgesPerTransactionNotPerBoundary pins that the max-age
// boundary reacts to the age of what is un-emitted, not to how many boundaries
// have passed (the old lookahead counter flushed at every L-th boundary
// regardless). It runs under EmissionMaxAgeAll because the aging transactions sit
// in the open block, which the pending scope never ages. With L=3, tx 0 from
// batch 1 is sealed at boundary 3 (cutoff 1) after two no-op boundaries; tx 1
// is then fed in batch 5, so boundaries 5 and 6 do nothing and boundary 7 seals
// it. A boundary counter would seal at 6.
func TestMaxAgeEmissionAgesPerTransactionNotPerBoundary(t *testing.T) {
	policy := newScriptedPolicy()
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 3)
	if err := builder.SetEmissionMode(EmissionMaxAgeAll); err != nil {
		t.Fatalf("set mode: %v", err)
	}

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil {
		t.Fatalf("process tx 0: %v", err)
	}
	for _, h := range []uint64{1, 2} {
		out, err := builder.EndTxnBatch(h)
		if err != nil {
			t.Fatalf("end batch %d: %v", h, err)
		}
		if len(out) != 0 {
			t.Fatalf("expected no emission at boundary %d (tx 0 not yet stale), got %d", h, len(out))
		}
	}
	out, err := builder.EndTxnBatch(3)
	if err != nil {
		t.Fatalf("end batch 3: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one block at boundary 3 (tx 0 reached max age), got %d", len(out))
	}
	if !out[0].Forced {
		t.Fatalf("expected the boundary-3 block to be forced")
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{0}) {
		t.Fatalf("expected boundary-3 block [0], got %v", got)
	}

	if out, err := builder.EndTxnBatch(4); err != nil || len(out) != 0 {
		t.Fatalf("end batch 4 (empty): out=%d err=%v", len(out), err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 5, 1); err != nil {
		t.Fatalf("process tx 1: %v", err)
	}
	for _, h := range []uint64{5, 6} {
		out, err := builder.EndTxnBatch(h)
		if err != nil {
			t.Fatalf("end batch %d: %v", h, err)
		}
		if len(out) != 0 {
			t.Fatalf("expected no emission at boundary %d (tx 1 not yet stale), got %d", h, len(out))
		}
	}
	out, err = builder.EndTxnBatch(7)
	if err != nil {
		t.Fatalf("end batch 7: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one block at boundary 7 (tx 1 reached max age), got %d", len(out))
	}
	if !out[0].Forced {
		t.Fatalf("expected the boundary-7 block to be forced")
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("expected boundary-7 block [1], got %v", got)
	}
	if policy.forceEmit != 2 {
		t.Fatalf("expected exactly two force emissions, got %d", policy.forceEmit)
	}
}

// TestMaxAgeEmissionNoStaleNoWork checks the hasStale fast path under
// EmissionMaxAgeAll (so both legs, open block and pending, are evaluated): with a
// young open block and a young pending entry, boundaries whose cutoff is below
// both emit nothing, never ask the policy to seal, and do not re-offer pending
// entries. The batch IDs sit above the underflow guard (L=5, batches >= 10) so
// hasStale is genuinely evaluated at every boundary.
func TestMaxAgeEmissionNoStaleNoWork(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferAlways[1] = true // permanently pending
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 5)
	if err := builder.SetEmissionMode(EmissionMaxAgeAll); err != nil {
		t.Fatalf("set mode: %v", err)
	}

	if _, err := builder.ProcessTx(newTestTx(0), 10, 0); err != nil { // included
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 10, 1); err != nil { // pending
		t.Fatalf("process tx 1: %v", err)
	}
	pushesBefore := len(policy.pushCalls)
	for h := uint64(10); h <= 13; h++ { // cutoffs 6..9: both legs young
		out, err := builder.EndTxnBatch(h)
		if err != nil {
			t.Fatalf("end batch %d: %v", h, err)
		}
		if len(out) != 0 {
			t.Fatalf("expected no emission at boundary %d, got %d", h, len(out))
		}
	}
	if policy.forceEmit != 0 {
		t.Fatalf("expected no force emission while nothing is stale, got %d", policy.forceEmit)
	}
	if len(policy.pushCalls) != pushesBefore {
		t.Fatalf("expected no pending replay while nothing is stale, pushCalls grew by %d", len(policy.pushCalls)-pushesBefore)
	}
	if got := len(assembler.current); got != 1 {
		t.Fatalf("expected the open block untouched (1 tx), got %d", got)
	}
	if got := builder.pending.len(); got != 1 {
		t.Fatalf("expected pending untouched (1 entry), got %d", got)
	}
}

// TestMaxAgeEmissionYoungPendingJoinsStaleFlush checks that a flush replays the
// whole pending queue, not just the stale entries: a young deferred transaction
// is pulled into the block that is sealed because of the stale one, so the
// flushed block may hold transactions from batches later than the cutoff. It
// runs under EmissionMaxAgeAll because the stale transaction is the open
// block's own.
func TestMaxAgeEmissionYoungPendingJoinsStaleFlush(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferOnce[1] = true
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 3)
	if err := builder.SetEmissionMode(EmissionMaxAgeAll); err != nil {
		t.Fatalf("set mode: %v", err)
	}

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil { // included, batch 1
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 3, 1); err != nil { // deferred, batch 3
		t.Fatalf("process tx 1: %v", err)
	}
	out, err := builder.EndTxnBatch(3) // cutoff 1: tx 0 stale, tx 1 young
	if err != nil {
		t.Fatalf("end batch 3: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one block, got %d", len(out))
	}
	if !out[0].Forced {
		t.Fatalf("expected the boundary block to be forced")
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{0, 1}) {
		t.Fatalf("expected forced block [0 1] with the young tx pulled in, got %v", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected an empty open block after the seal, got %d txs", got)
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending empty, got %d", got)
	}
}

// TestMaxAgeEmissionYoungPendingJoinsStaleFlushDefaultMode is the default-mode
// twin: with a stale pending tx 0 (batch 1) and a young pending tx 1 (batch 3)
// and an empty open block, the boundary replays both into the block and seals
// [0 1], rather than sealing [0] and leaving tx 1 for a later refill.
func TestMaxAgeEmissionYoungPendingJoinsStaleFlushDefaultMode(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferOnce[0] = true
	policy.deferOnce[1] = true
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 3)

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil { // deferred, batch 1
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 3, 1); err != nil { // deferred, batch 3
		t.Fatalf("process tx 1: %v", err)
	}
	out, err := builder.EndTxnBatch(3) // cutoff 1: tx 0 stale, tx 1 young
	if err != nil {
		t.Fatalf("end batch 3: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one forced block, got %d", len(out))
	}
	if !out[0].Forced {
		t.Fatalf("expected the boundary block to be forced")
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{0, 1}) {
		t.Fatalf("expected [0 1] (young pending tx replayed alongside the stale one), got %v", got)
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending empty, got %d", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected an empty open block after the seal, got %d txs", got)
	}
}

// TestMaxAgeEmissionPendingScopeIgnoresOpenBlockAge pins the default mode: an
// open block whose oldest transaction is far past L is never sealed on its own
// account (it stays open across boundaries 1..12 here with L=3), but as soon as
// a pending transaction reaches L the stale one is pulled in and the block is
// sealed.
func TestMaxAgeEmissionPendingScopeIgnoresOpenBlockAge(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferOnce[1] = true
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 3) // default EmissionMaxAge (pending scope)

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil { // included, batch 1
		t.Fatalf("process tx 0: %v", err)
	}
	for h := uint64(1); h <= 10; h++ {
		out, err := builder.EndTxnBatch(h)
		if err != nil {
			t.Fatalf("end batch %d: %v", h, err)
		}
		if len(out) != 0 {
			t.Fatalf("expected the open block to stay open at boundary %d (nothing pending), got %d blocks", h, len(out))
		}
	}
	if policy.forceEmit != 0 {
		t.Fatalf("expected no force emission from open-block age alone, got %d", policy.forceEmit)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 11, 1); err != nil { // deferred, batch 11
		t.Fatalf("process tx 1: %v", err)
	}
	for _, h := range []uint64{11, 12} { // cutoffs 9, 10: tx 1 not yet stale
		if out, err := builder.EndTxnBatch(h); err != nil || len(out) != 0 {
			t.Fatalf("end batch %d: out=%d err=%v", h, len(out), err)
		}
	}
	out, err := builder.EndTxnBatch(13) // cutoff 11: pending tx 1 stale
	if err != nil {
		t.Fatalf("end batch 13: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one forced block once the pending tx reached max age, got %d", len(out))
	}
	if !out[0].Forced {
		t.Fatalf("expected the boundary block to be forced")
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{0, 1}) {
		t.Fatalf("expected [0 1] (stale pending tx pulled into the long-open block), got %v", got)
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending empty, got %d", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected an empty open block after the seal, got %d txs", got)
	}
}

// TestMaxAgeEmissionPendingScopeSealsYoungBlockForReplayedTx checks that under
// the default mode the seal is triggered by the pulled-in pending transaction
// alone: the open block is young (nothing in it has aged), yet once the stale
// pending tx 0 is pulled in the block is sealed rather than left open with it.
func TestMaxAgeEmissionPendingScopeSealsYoungBlockForReplayedTx(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferOnce[0] = true
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 3)

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil { // deferred, batch 1
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 3, 1); err != nil { // included, batch 3 (young)
		t.Fatalf("process tx 1: %v", err)
	}
	out, err := builder.EndTxnBatch(3) // cutoff 1: pending tx 0 stale, open block young
	if err != nil {
		t.Fatalf("end batch 3: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one forced block, got %d", len(out))
	}
	if !out[0].Forced {
		t.Fatalf("expected the boundary block to be forced")
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{1, 0}) {
		t.Fatalf("expected the young block sealed with the pulled-in tx, [1 0], got %v", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected an empty open block after the seal, got %d txs", got)
	}
}

// TestMaxAgeEmissionStalePendingNeedsFreshBlock covers the case where a stale
// pending transaction does not fit the open block and the policy seals on the
// failed push: the young open block is emitted naturally, the stale transaction
// is placed into the fresh block, and that block is then force-sealed. Two
// blocks, one natural and one forced.
func TestMaxAgeEmissionStalePendingNeedsFreshBlock(t *testing.T) {
	policy := newScriptedPolicy()
	policy.flushEvery = 2 // a block holds two txs; a third seals it
	policy.deferOnce[0] = true
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 10)

	if _, err := builder.ProcessTx(newTestTx(0), 11, 0); err != nil { // deferred, batch 11
		t.Fatalf("process tx 0: %v", err)
	}
	if out, err := builder.EndTxnBatch(11); err != nil || len(out) != 0 { // cutoff 2: nothing stale
		t.Fatalf("end batch 11: out=%d err=%v", len(out), err)
	}
	for _, seq := range []uint64{1, 2} { // young open block [1 2], batch 20
		if _, err := builder.ProcessTx(newTestTx(seq), 20, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	out, err := builder.EndTxnBatch(20) // cutoff 11: tx 0 stale in pending
	if err != nil {
		t.Fatalf("end batch 20: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("expected a natural block plus a forced block, got %d", len(out))
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{1, 2}) || out[0].Forced {
		t.Fatalf("expected natural block [1 2] (forced=false), got %v (forced=%v)", got, out[0].Forced)
	}
	if got := nonces(out[1].Block.Transactions()); !slices.Equal(got, []uint64{0}) || !out[1].Forced {
		t.Fatalf("expected forced block [0], got %v (forced=%v)", got, out[1].Forced)
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending empty, got %d", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected an empty open block after the flush, got %d txs", got)
	}
}

// TestMaxAgeEmissionStalePendingDeclinedForcesYoungBlock covers the other
// no-fit case: the policy declines the stale transaction against the non-empty
// young open block without sealing (as the cross-worker emit-trigger probe
// does). The builder then force-seals the young block to make room, places the
// stale transaction into the fresh block, and force-seals that too. Two forced
// blocks, the first holding no stale transaction.
func TestMaxAgeEmissionStalePendingDeclinedForcesYoungBlock(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferOnce[0] = true          // first observation: goes pending
	policy.deferWhileNonEmpty[0] = true // retries: declined until the block is empty
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 10)

	if _, err := builder.ProcessTx(newTestTx(0), 11, 0); err != nil { // deferred, batch 11
		t.Fatalf("process tx 0: %v", err)
	}
	if out, err := builder.EndTxnBatch(11); err != nil || len(out) != 0 { // cutoff 2: nothing stale
		t.Fatalf("end batch 11: out=%d err=%v", len(out), err)
	}
	for _, seq := range []uint64{1, 2} { // young open block [1 2], batch 20
		if _, err := builder.ProcessTx(newTestTx(seq), 20, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	out, err := builder.EndTxnBatch(20) // cutoff 11: tx 0 stale, declined by [1 2]
	if err != nil {
		t.Fatalf("end batch 20: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("expected two forced blocks, got %d", len(out))
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{1, 2}) || !out[0].Forced {
		t.Fatalf("expected forced young block [1 2], got %v (forced=%v)", got, out[0].Forced)
	}
	if got := nonces(out[1].Block.Transactions()); !slices.Equal(got, []uint64{0}) || !out[1].Forced {
		t.Fatalf("expected forced block [0], got %v (forced=%v)", got, out[1].Forced)
	}
	if policy.forceEmit != 2 {
		t.Fatalf("expected two force emissions, got %d", policy.forceEmit)
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending empty, got %d", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected an empty open block after the flush, got %d txs", got)
	}
}

// TestMaxAgeEmissionSameSenderStaleChain checks a stale same-sender chain: the
// head is ready and the sibling blocked behind it; at the boundary both are
// pulled into the block in nonce order and sealed together.
func TestMaxAgeEmissionSameSenderStaleChain(t *testing.T) {
	sender := common.HexToAddress("0xaa")
	policy := newScriptedPolicy()
	policy.deferOnce[0] = true
	assembler := &fakeAssembler{senderBySeq: map[uint64]common.Address{0: sender, 1: sender}}
	builder := NewTxnBatchBuilder(policy, assembler, 2)

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil { // deferred (ready)
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 1, 1); err != nil { // blocked behind tx 0
		t.Fatalf("process tx 1: %v", err)
	}
	if out, err := builder.EndTxnBatch(1); err != nil || len(out) != 0 { // cutoff 0
		t.Fatalf("end batch 1: out=%d err=%v", len(out), err)
	}
	out, err := builder.EndTxnBatch(2) // cutoff 1: both stale
	if err != nil {
		t.Fatalf("end batch 2: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one block, got %d", len(out))
	}
	if !out[0].Forced {
		t.Fatalf("expected the boundary block to be forced")
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{0, 1}) {
		t.Fatalf("expected the chain sealed in nonce order [0 1], got %v", got)
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending empty, got %d", got)
	}
}

// TestEmissionModeParseAndReject pins the flag spellings, the String round
// trip, and that unknown modes are rejected by both the parser and the builder.
func TestEmissionModeParseAndReject(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want EmissionMode
	}{{"maxage", EmissionMaxAge}, {"maxage-all", EmissionMaxAgeAll}, {"lookahead", EmissionLookahead}} {
		got, err := ParseEmissionMode(tc.in)
		if err != nil || got != tc.want {
			t.Fatalf("ParseEmissionMode(%q) = (%v, %v), want %v", tc.in, got, err, tc.want)
		}
		if got.String() != tc.in {
			t.Fatalf("%v.String() = %q, want %q", got, got.String(), tc.in)
		}
	}
	if _, err := ParseEmissionMode("periodic"); err == nil {
		t.Fatalf("expected an error for an unknown mode")
	}
	builder := NewTxnBatchBuilder(newScriptedPolicy(), &fakeAssembler{}, 3)
	if err := builder.SetEmissionMode(EmissionMode(42)); err == nil {
		t.Fatalf("expected SetEmissionMode to reject an unknown mode")
	}
}

// TestLookaheadEmissionFlushesEveryKthBoundaryRegardlessOfAge is the counterpart
// of TestMaxAgeEmissionAgesPerTransactionNotPerBoundary under the original
// barrier: with L=3 the builder drains at boundaries 3 and 6 by count, so tx 1
// fed in batch 5 is sealed at boundary 6 (where the max-age rule would wait until
// 7), and boundary 3 seals tx 0 as before.
func TestLookaheadEmissionFlushesEveryKthBoundaryRegardlessOfAge(t *testing.T) {
	policy := newScriptedPolicy()
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 3)
	if err := builder.SetEmissionMode(EmissionLookahead); err != nil {
		t.Fatalf("set emission mode: %v", err)
	}

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil {
		t.Fatalf("process tx 0: %v", err)
	}
	for _, h := range []uint64{1, 2} {
		if out, err := builder.EndTxnBatch(h); err != nil || len(out) != 0 {
			t.Fatalf("end batch %d: out=%d err=%v", h, len(out), err)
		}
	}
	out, err := builder.EndTxnBatch(3)
	if err != nil {
		t.Fatalf("end batch 3: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected the third boundary to drain one block, got %d", len(out))
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{0}) {
		t.Fatalf("expected the third boundary to drain [0], got %v", got)
	}
	if !out[0].Forced {
		t.Fatalf("expected the boundary-3 barrier block to be forced")
	}
	if out, err := builder.EndTxnBatch(4); err != nil || len(out) != 0 {
		t.Fatalf("end batch 4: out=%d err=%v", len(out), err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 5, 1); err != nil {
		t.Fatalf("process tx 1: %v", err)
	}
	if out, err := builder.EndTxnBatch(5); err != nil || len(out) != 0 {
		t.Fatalf("end batch 5: out=%d err=%v", len(out), err)
	}
	out, err = builder.EndTxnBatch(6)
	if err != nil {
		t.Fatalf("end batch 6: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected the sixth boundary to drain one block by count, got %d", len(out))
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("expected the sixth boundary to drain [1], got %v", got)
	}
	if !out[0].Forced {
		t.Fatalf("expected the boundary-6 barrier block to be forced")
	}
	if policy.forceEmit != 2 {
		t.Fatalf("expected one force emission per barrier (2), got %d", policy.forceEmit)
	}
}

// TestLookaheadEmissionBoundaryDrainKeepsLastUnderfilledCurrentBlock is the
// original barrier behavior, kept under EmissionLookahead: at the L-th boundary
// the open block is force-sealed first, then pending is replayed into a fresh
// block that is left open, so the deferred tx 1 ends up alone in the open block
// rather than pulled into the sealed one.
func TestLookaheadEmissionBoundaryDrainKeepsLastUnderfilledCurrentBlock(t *testing.T) {
	policy := newScriptedPolicy()
	policy.deferOnce[1] = true
	assembler := &fakeAssembler{}
	builder := NewTxnBatchBuilder(policy, assembler, 2)
	if err := builder.SetEmissionMode(EmissionLookahead); err != nil {
		t.Fatalf("set emission mode: %v", err)
	}

	if _, err := builder.ProcessTx(newTestTx(0), 1, 0); err != nil {
		t.Fatalf("process tx 0: %v", err)
	}
	if _, err := builder.ProcessTx(newTestTx(1), 1, 1); err != nil {
		t.Fatalf("process tx 1: %v", err)
	}
	if out, err := builder.EndTxnBatch(1); err != nil || len(out) != 0 {
		t.Fatalf("end batch 1: out=%d err=%v", len(out), err)
	}
	if _, err := builder.ProcessTx(newTestTx(2), 2, 2); err != nil {
		t.Fatalf("process tx 2: %v", err)
	}
	out, err := builder.EndTxnBatch(2)
	if err != nil {
		t.Fatalf("end batch 2: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected exactly one boundary emission, got %d", len(out))
	}
	if !out[0].Forced {
		t.Fatalf("expected the barrier block to be forced")
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{0, 2}) {
		t.Fatalf("expected the barrier to seal [0 2] first, got %v", got)
	}
	if builder.pending.len() != 0 {
		t.Fatalf("expected pending queue empty after replay, got %d", builder.pending.len())
	}
	if got := nonces(assembler.current); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("expected deferred tx 1 replayed into the open block and kept there, got %v", got)
	}
}
