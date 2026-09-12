package repack

import (
	"slices"
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

// veryBadTx builds a 21k-gas transaction; the fakeAssembler leaves metadata
// empty, so every candidate after the first is RAW-clean and very_bad defers it
// on first pass — exactly the case the pre-emit fill is meant to recover.
func veryBadTx(nonce uint64) *types.Transaction {
	return types.NewTransaction(nonce, common.HexToAddress("0x1"), nil, 21_000, nil, nil)
}

// TestVeryBadBuilderPreEmitFillTopsOffOpenBlockAtBoundary drives very_bad through
// the builder. Every tx after the first is RAW-clean and deferred on first pass;
// at the boundary where batch 1 reaches max age (L=2), the pre-emit top-off pulls
// the whole pending queue, the stale batch-1 txs and the young batch-2 tx alike,
// into the open block (so it is not sealed under-filled) and the block is then
// sealed.
//
// GasLimit 200k keeps the 5% warm-up (10k) below a single 21k tx, so only the first
// tx is admitted blindly and tx1+ defer on conflict — isolating the top-off logic
// from the warm-up (which has its own tests).
func TestVeryBadBuilderPreEmitFillTopsOffOpenBlockAtBoundary(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 200_000})
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 2)

	// Batch 1: tx0 admitted into the empty block; tx1, tx2 RAW-clean -> pending.
	for seq := uint64(0); seq < 3; seq++ {
		if out, err := builder.ProcessTx(veryBadTx(seq), 1, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		} else if len(out) != 0 {
			t.Fatalf("expected no emission during batch 1, got %d at seq %d", len(out), seq)
		}
	}
	if _, err := builder.EndTxnBatch(1); err != nil {
		t.Fatalf("end batch 1: %v", err)
	}
	// Batch 2: tx3 RAW-clean -> pending.
	if out, err := builder.ProcessTx(veryBadTx(3), 2, 3); err != nil {
		t.Fatalf("process tx 3: %v", err)
	} else if len(out) != 0 {
		t.Fatalf("expected no emission for tx 3, got %d", len(out))
	}
	if got := builder.pending.len(); got != 3 {
		t.Fatalf("expected 3 deferred RAW-clean txs in pending, got %d", got)
	}

	// Boundary 2 (cutoff 1): tx1, tx2 and the young tx3 top off the open block
	// [tx0] through RetryPushCandidate, then the block is force-sealed as [0 1 2 3].
	out, err := builder.EndTxnBatch(2)
	if err != nil {
		t.Fatalf("end batch 2: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one forced block at the boundary, got %d", len(out))
	}
	if !out[0].Forced {
		t.Fatalf("expected the boundary block to be forced")
	}
	if got := nonces(out[0].Block.Transactions()); !slices.Equal(got, []uint64{0, 1, 2, 3}) {
		t.Fatalf("expected forced block [0 1 2 3] in source order, got %v", got)
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending drained by the top-off, got %d", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected an empty open block after the seal, got %v", nonces(types.Transactions(assembler.current)))
	}
}

// TestVeryBadBuilderPreEmitFillExhaustsPendingAtBoundary checks the overflow path
// at a max-age boundary (L=1, so everything is stale): the top-off fills the
// current block to capacity and emits it, then cascades the overflow into a fresh
// block. The whole window's pending is exhausted (across as many blocks as it
// needs) rather than one block being emitted and the overflow stranded in
// pending, and the under-filled tail is force-sealed because it is stale too.
func TestVeryBadBuilderPreEmitFillExhaustsPendingAtBoundary(t *testing.T) {
	// Exactly two 21k txs fit per block.
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 42_000})
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 1)

	// tx0 admitted; tx1, tx2 RAW-clean -> pending.
	for seq := uint64(0); seq < 3; seq++ {
		if _, err := builder.ProcessTx(veryBadTx(seq), 1, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	if got := builder.pending.len(); got != 2 {
		t.Fatalf("expected tx1 and tx2 pending, got %d", got)
	}

	// Boundary 1 (cutoff 1, everything stale): top off tx1 (block full at tx0+tx1),
	// then tx2 overflows -> emit [tx0,tx1] naturally and cascade tx2 into a fresh
	// block. That tail [tx2] is stale, so it is force-sealed at the boundary too.
	out, err := builder.EndTxnBatch(1)
	if err != nil {
		t.Fatalf("end batch 1: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("expected the full block plus the forced tail, got %d blocks", len(out))
	}
	first := out[0].Block.Transactions()
	if first.Len() != 2 || first[0].Nonce() != 0 || first[1].Nonce() != 1 {
		t.Fatalf("expected emitted full block [0 1], got %v", nonces(first))
	}
	if out[0].Forced {
		t.Fatalf("expected the full block to be a natural emission")
	}
	if tail := out[1].Block.Transactions(); tail.Len() != 1 || tail[0].Nonce() != 2 {
		t.Fatalf("expected tail block [2], got %v", nonces(tail))
	}
	if !out[1].Forced {
		t.Fatalf("expected the tail block to be forced")
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending exhausted at boundary, got %d", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected an empty open block after the boundary, got %v", nonces(types.Transactions(assembler.current)))
	}
}

// TestVeryBadBuilderBoundaryDrainBadPacksBlockAfterOverflow pins that EVERY block
// produced during the drain is bad-packed — including the one opened right after a
// bad-pack pass overflows and seals a block. The deferred pool is a c-chain
// [tx2,tx3,tx4] that overflows the first drain block, followed by a non-adjacent
// d-conflict pair [tx4 writes d, tx5 independent, tx6 reads d]. After [tx2,tx3] seals
// (tx4 overflows), the next block must again bad-pack: seed tx4, skip independent tx5,
// pull in conflicting tx6 -> [tx4,tx6] (RAW depth 2). Falling through to a sequential
// fill after the overflow would instead pack the adjacent [tx4,tx5] and split the
// tx4->tx6 chain, so this test fails if the bad-pack-overflow path stops re-packing.
// With L=1 every deferred tx is stale at the boundary, so the independent tx5 that
// ends up alone in the tail is force-sealed as a fourth block.
func TestVeryBadBuilderBoundaryDrainBadPacksBlockAfterOverflow(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 42_000}) // two 21k txs per block
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{
		metadataBySeq: map[uint64]TxMetadata{
			0: {WriteSet: AccessSet{"a": {}}},                              // seeds streaming block
			1: {ReadSet: AccessSet{"a": {}}},                               // conflicts tx0 -> [tx0,tx1] full
			2: {WriteSet: AccessSet{"c": {}}},                              // clean vs a -> deferred; c-chain head
			3: {ReadSet: AccessSet{"c": {}}, WriteSet: AccessSet{"c": {}}}, // chains on tx2 -> [tx2,tx3] full
			4: {ReadSet: AccessSet{"c": {}}, WriteSet: AccessSet{"d": {}}}, // reads c (overflows [tx2,tx3]); writes d
			5: {WriteSet: AccessSet{"e": {}}},                              // independent -> deferred
			6: {ReadSet: AccessSet{"d": {}}},                               // reads d -> conflicts tx4 (non-adjacent)
		},
	}
	builder := newTestTxnBatchBuilder(policy, assembler, 1)

	for seq := uint64(0); seq < 7; seq++ {
		if _, err := builder.ProcessTx(veryBadTx(seq), 1, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	if got := builder.pending.len(); got != 5 {
		t.Fatalf("expected tx2..tx6 pending, got %d", got)
	}

	out, err := builder.EndTxnBatch(1)
	if err != nil {
		t.Fatalf("end batch 1: %v", err)
	}
	// Three blocks seal naturally during the drain: [tx0,tx1] (streaming), [tx2,tx3]
	// (c-chain overflow), [tx4,tx6] (bad-packed after the overflow). tx5 lands in
	// the tail, which is stale and therefore force-sealed as a fourth block.
	if len(out) != 4 {
		t.Fatalf("expected three natural blocks plus the forced tail, got %d", len(out))
	}
	if b0 := out[0].Block.Transactions(); b0.Len() != 2 || b0[0].Nonce() != 0 || b0[1].Nonce() != 1 {
		t.Fatalf("expected streaming block [0 1], got %v", nonces(b0))
	}
	if b1 := out[1].Block.Transactions(); b1.Len() != 2 || b1[0].Nonce() != 2 || b1[1].Nonce() != 3 {
		t.Fatalf("expected c-chain block [2 3], got %v", nonces(b1))
	}
	b2 := out[2].Block.Transactions()
	if b2.Len() != 2 || b2[0].Nonce() != 4 || b2[1].Nonce() != 6 {
		t.Fatalf("expected bad-packed post-overflow block [4 6] (not sequential [4 5]), got %v", nonces(b2))
	}
	if out[2].Packed == nil {
		t.Fatalf("expected packed block metadata on the post-overflow block")
	} else if out[2].Packed.LongestChain != 2 {
		t.Fatalf("expected post-overflow block RAW depth 2 (tx4->tx6), got %d", out[2].Packed.LongestChain)
	}
	if tail := out[3].Block.Transactions(); tail.Len() != 1 || tail[0].Nonce() != 5 {
		t.Fatalf("expected tail block [5], got %v", nonces(tail))
	}
	if !out[3].Forced {
		t.Fatalf("expected the tail block to be forced")
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending exhausted at boundary, got %d", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected an empty open block after the boundary, got %v", nonces(types.Transactions(assembler.current)))
	}
}

// TestVeryBadBuilderBoundaryDrainBadPacksBeforeSequentialFill is the decisive check
// that the boundary drain re-packs the deferred pool "in a bad way" (RAW-preferring)
// before topping it off sequentially, rather than packing it in pure source order.
//
// At the boundary the pending pool is [tx2 writes C, tx3 independent, tx4 reads C].
// tx2 and tx4 conflict but are NOT adjacent in source order. A pure sequential fill
// would pack the adjacent pair [tx2,tx3] and split the tx2->tx4 RAW chain across two
// blocks. Bad-packing instead seeds a fresh block with tx2, skips the independent
// tx3, and pulls in the conflicting tx4 — grouping [tx2,tx4] into one block (RAW
// depth 2) and deferring tx3, which (stale under L=1) is then force-sealed alone.
func TestVeryBadBuilderBoundaryDrainBadPacksBeforeSequentialFill(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 42_000}) // two 21k txs per block
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{
		metadataBySeq: map[uint64]TxMetadata{
			0: {WriteSet: AccessSet{"a": {}}}, // seeds the streaming block, writes a
			1: {ReadSet: AccessSet{"a": {}}},  // RAW conflict with tx0 -> fills [tx0,tx1]
			2: {WriteSet: AccessSet{"c": {}}}, // RAW-clean vs a -> deferred; writes c
			3: {WriteSet: AccessSet{"d": {}}}, // RAW-clean, independent -> deferred
			4: {ReadSet: AccessSet{"c": {}}},  // RAW-clean vs a -> deferred; reads c (conflicts tx2)
		},
	}
	builder := newTestTxnBatchBuilder(policy, assembler, 1)

	// Streaming: tx0 seeds the block, tx1 conflicts and fills [tx0,tx1], and tx2..tx4
	// are all RAW-clean against {a} so they defer to pending.
	for seq := uint64(0); seq < 5; seq++ {
		if _, err := builder.ProcessTx(veryBadTx(seq), 1, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	if got := builder.pending.len(); got != 3 {
		t.Fatalf("expected tx2, tx3, tx4 pending, got %d", got)
	}

	out, err := builder.EndTxnBatch(1)
	if err != nil {
		t.Fatalf("end batch 1: %v", err)
	}
	// Two blocks seal naturally during the drain: the streaming [tx0,tx1], then the
	// bad-packed [tx2,tx4]; the independent tx3 lands in the tail, which is stale
	// and therefore force-sealed as a third block.
	if len(out) != 3 {
		t.Fatalf("expected two natural blocks plus the forced tail, got %d", len(out))
	}
	if first := out[0].Block.Transactions(); first.Len() != 2 || first[0].Nonce() != 0 || first[1].Nonce() != 1 {
		t.Fatalf("expected streaming block [0 1], got %v", nonces(first))
	}
	second := out[1].Block.Transactions()
	if second.Len() != 2 || second[0].Nonce() != 2 || second[1].Nonce() != 4 {
		t.Fatalf("expected bad-packed block [2 4] (conflict grouped, tx3 skipped), got %v", nonces(second))
	}
	// The grouped block carries the reconstructed RAW chain tx2->tx4 (depth 2), which a
	// sequential [tx2,tx3] fill would not.
	if out[1].Packed == nil {
		t.Fatalf("expected packed block metadata on the bad-packed block")
	} else if out[1].Packed.LongestChain != 2 {
		t.Fatalf("expected bad-packed block to have RAW depth 2, got %d", out[1].Packed.LongestChain)
	}
	if tail := out[2].Block.Transactions(); tail.Len() != 1 || tail[0].Nonce() != 3 {
		t.Fatalf("expected tail block [3], got %v", nonces(tail))
	}
	if !out[2].Forced {
		t.Fatalf("expected the tail block to be forced")
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending exhausted at boundary, got %d", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected an empty open block after the boundary, got %v", nonces(types.Transactions(assembler.current)))
	}
}

// TestVeryBadBuilderFinishBadPacksOverflowAndForceEmitsTail covers the end-of-stream
// (Finish) drain, drainFiller, exercising both the bad-pack overflow cascade and the
// tail force-emit. The deferred pool is a RAW chain on key c [tx2,tx3,tx4] (each reads and
// writes c) that is clean against the full streaming block [tx0,tx1] (on key a).
// Finish: (1) tops off and seals the full streaming block [tx0,tx1]; (2) bad-packs the
// chain into [tx2,tx3] until tx4 overflows the block, reseeding a fresh one; (3)
// force-emits the under-filled tail [tx4]. Every deferred tx is emitted — the final
// block is not stranded at end-of-stream.
func TestVeryBadBuilderFinishBadPacksOverflowAndForceEmitsTail(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 42_000}) // two 21k txs per block
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{
		metadataBySeq: map[uint64]TxMetadata{
			0: {WriteSet: AccessSet{"a": {}}},                              // seeds streaming block
			1: {ReadSet: AccessSet{"a": {}}},                               // conflicts tx0 -> [tx0,tx1] full
			2: {ReadSet: AccessSet{"c": {}}, WriteSet: AccessSet{"c": {}}}, // clean vs a -> deferred; c-chain head
			3: {ReadSet: AccessSet{"c": {}}, WriteSet: AccessSet{"c": {}}}, // reads/writes c -> chains on tx2
			4: {ReadSet: AccessSet{"c": {}}, WriteSet: AccessSet{"c": {}}}, // reads/writes c -> chains on tx3
		},
	}
	builder := newTestTxnBatchBuilder(policy, assembler, 100) // large max age: nothing is stale before Finish

	for seq := uint64(0); seq < 5; seq++ {
		if _, err := builder.ProcessTx(veryBadTx(seq), 1, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	if got := builder.pending.len(); got != 3 {
		t.Fatalf("expected the c-chain tx2,tx3,tx4 pending, got %d", got)
	}

	out, err := builder.Finish()
	if err != nil {
		t.Fatalf("finish: %v", err)
	}
	if len(out) != 3 {
		t.Fatalf("expected three blocks at end-of-stream, got %d", len(out))
	}
	if b0 := out[0].Block.Transactions(); b0.Len() != 2 || b0[0].Nonce() != 0 || b0[1].Nonce() != 1 {
		t.Fatalf("expected streaming block [0 1], got %v", nonces(b0))
	}
	b1 := out[1].Block.Transactions()
	if b1.Len() != 2 || b1[0].Nonce() != 2 || b1[1].Nonce() != 3 {
		t.Fatalf("expected bad-packed chain block [2 3], got %v", nonces(b1))
	}
	if out[1].Packed == nil {
		t.Fatalf("expected packed block metadata on the bad-packed chain block")
	} else if out[1].Packed.LongestChain != 2 {
		t.Fatalf("expected bad-packed chain block RAW depth 2, got %d", out[1].Packed.LongestChain)
	}
	b2 := out[2].Block.Transactions()
	if b2.Len() != 1 || b2[0].Nonce() != 4 {
		t.Fatalf("expected force-emitted tail [4], got %v", nonces(b2))
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending fully drained at end-of-stream, got %d", got)
	}
	if got := len(assembler.current); got != 0 {
		t.Fatalf("expected no open block after Finish, got %d", got)
	}
}

// TestVeryBadBuilderPostEmitReplayUsesFirstPassAdmission is the decisive check for
// the retry scoping: when a mid-stream emit opens a fresh block, the post-emit
// pending replay must use first-pass admission (retry=false), NOT the end-of-block
// top-off. So a RAW-clean pending tx is re-deferred (the fresh block keeps its
// conflict-only character) rather than greedily packed.
func TestVeryBadBuilderPostEmitReplayUsesFirstPassAdmission(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 42_000}) // two 21k txs per block
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{
		metadataBySeq: map[uint64]TxMetadata{
			0: {WriteSet: AccessSet{"x": {}}},                              // seeds block, writes x
			1: {ReadSet: AccessSet{"y": {}}, WriteSet: AccessSet{"y": {}}}, // RAW-clean vs x -> deferred
			2: {ReadSet: AccessSet{"x": {}}},                               // RAW conflict (reads x) -> included
			3: {ReadSet: AccessSet{"x": {}}},                               // RAW conflict, overflows the full block
		},
	}
	builder := newTestTxnBatchBuilder(policy, assembler, 100) // large max age: no boundary flush

	var out []*EmittedBlock
	for seq := uint64(0); seq < 4; seq++ {
		o, err := builder.ProcessTx(veryBadTx(seq), 1, seq)
		if err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
		out = append(out, o...)
	}

	// tx3 (RAW conflict) is admitted but overflows [tx0,tx2] -> mid-stream emit.
	if len(out) != 1 {
		t.Fatalf("expected one mid-stream emit, got %d", len(out))
	}
	txs := out[0].Block.Transactions()
	if txs.Len() != 2 || txs[0].Nonce() != 0 || txs[1].Nonce() != 2 {
		t.Fatalf("expected emitted block [0 2], got %v", nonces(txs))
	}
	// Post-emit replay seeds the fresh block with tx1 (empty-block rule), then
	// re-defers RAW-clean tx3 (reads x; the fresh block writes only y) instead of
	// packing it. Under the (incorrect) all-retry behavior tx3 would also land here.
	if got := len(assembler.current); got != 1 || assembler.current[0].Nonce() != 1 {
		t.Fatalf("expected only tx1 in the fresh block (tx3 re-deferred), got %v", nonces(types.Transactions(assembler.current)))
	}
	if got := builder.pending.len(); got != 1 {
		t.Fatalf("expected RAW-clean tx3 re-deferred to pending, got %d", got)
	}
}

// TestVeryBadPerBatchEmissionTopsOffBeforeForceEmit exercises the perBatchEmission
// path (untested by the max-age tests above): the pre-emit fill must top
// off the window's open block from pending before the per-batch force-emit, so the
// emitted block holds all txns rather than a singleton.
//
// GasLimit 100k keeps the 5% warm-up (5k) below a single 21k tx, so only tx0 is
// admitted blindly and tx1+ defer on conflict — isolating the top-off from the
// warm-up.
func TestVeryBadPerBatchEmissionTopsOffBeforeForceEmit(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 100_000})
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 1)
	builder.SetPerBatchEmission(100) // large ttl: nothing ages out

	// Window 0: tx0 admitted into the empty block; tx1, tx2 RAW-clean -> pending.
	for seq := uint64(0); seq < 3; seq++ {
		if _, err := builder.ProcessTx(veryBadTx(seq), 0, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	if got := builder.pending.len(); got != 2 {
		t.Fatalf("expected tx1 and tx2 pending, got %d", got)
	}

	out, err := builder.EndTxnBatch(0)
	if err != nil {
		t.Fatalf("end batch 0: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected exactly one block this window, got %d", len(out))
	}
	txs := out[0].Block.Transactions()
	if txs.Len() != 3 {
		t.Fatalf("expected pre-emit fill to top off the block to 3 txs (not a singleton), got %d", txs.Len())
	}
	for i := 0; i < txs.Len(); i++ {
		if txs[i].Nonce() != uint64(i) {
			t.Fatalf("expected source order at index %d, got nonce %d", i, txs[i].Nonce())
		}
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending drained, got %d", got)
	}
}

// TestVeryBadPerBatchEmissionOverflowRespectsServiceCap checks the overflow branch
// of the perBatchEmission pre-emit fill: when topping off overflows the block, the
// window emits exactly one (full) block and the overflow tx is held for the next
// window — the one-block-per-window service cap holds.
func TestVeryBadPerBatchEmissionOverflowRespectsServiceCap(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 42_000}) // two 21k txs per block
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 1)
	builder.SetPerBatchEmission(100)

	for seq := uint64(0); seq < 3; seq++ {
		if _, err := builder.ProcessTx(veryBadTx(seq), 0, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	if got := builder.pending.len(); got != 2 {
		t.Fatalf("expected tx1 and tx2 pending, got %d", got)
	}

	out, err := builder.EndTxnBatch(0)
	if err != nil {
		t.Fatalf("end batch 0: %v", err)
	}
	// Service cap: exactly one block emitted for this window.
	if len(out) != 1 {
		t.Fatalf("expected exactly one block (service cap), got %d", len(out))
	}
	txs := out[0].Block.Transactions()
	if txs.Len() != 2 || txs[0].Nonce() != 0 || txs[1].Nonce() != 1 {
		t.Fatalf("expected emitted full block [0 1], got %v", nonces(txs))
	}
	// The overflow tx2 was replayed into the next window's fresh, still-open block.
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending drained into next window, got %d", got)
	}
	if got := len(assembler.current); got != 1 || assembler.current[0].Nonce() != 2 {
		t.Fatalf("expected overflow tx2 held in next window's open block, got %v", nonces(types.Transactions(assembler.current)))
	}
}

// TestVeryBadPerBatchEmissionNextWindowReplayUsesFirstPassAdmission pins the
// retry=false scoping on perBatchEmission's step-3 (next-window) replay: when two
// survivors carry into the next window, the first seeds the fresh block and the
// second — RAW-clean against it — must re-defer, not be packed. This is the
// next-window analog of the post-emit guard, and is only observable when the
// fresh block is seeded NON-empty (so the empty-block rule no longer masks retry).
func TestVeryBadPerBatchEmissionNextWindowReplayUsesFirstPassAdmission(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 42_000}) // two 21k txs per block
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{
		metadataBySeq: map[uint64]TxMetadata{
			0: {WriteSet: AccessSet{"a": {}}},                              // seeds window block
			1: {ReadSet: AccessSet{"b": {}}, WriteSet: AccessSet{"b": {}}}, // RAW-clean -> deferred
			2: {ReadSet: AccessSet{"c": {}}, WriteSet: AccessSet{"c": {}}}, // RAW-clean -> deferred
			3: {ReadSet: AccessSet{"d": {}}, WriteSet: AccessSet{"d": {}}}, // RAW-clean -> deferred
		},
	}
	builder := newTestTxnBatchBuilder(policy, assembler, 1)
	builder.SetPerBatchEmission(100) // large ttl: nothing ages out

	// Window 0: tx0 seeds the block; tx1, tx2, tx3 are all RAW-clean -> pending.
	for seq := uint64(0); seq < 4; seq++ {
		if _, err := builder.ProcessTx(veryBadTx(seq), 0, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	if got := builder.pending.len(); got != 3 {
		t.Fatalf("expected tx1, tx2, tx3 pending, got %d", got)
	}

	out, err := builder.EndTxnBatch(0)
	if err != nil {
		t.Fatalf("end batch 0: %v", err)
	}
	// Step 1 top-off fills [tx0,tx1] and emits it (service cap), leaving tx2,tx3
	// pending. Step 3 then seeds the next window with tx2 (empty-block rule) and
	// re-defers RAW-clean tx3 via PushCandidate (retry=false) — even though tx3
	// would fit on gas. Under the incorrect retry=true, tx3 would be packed here.
	if len(out) != 1 {
		t.Fatalf("expected exactly one block for window 0, got %d", len(out))
	}
	txs := out[0].Block.Transactions()
	if txs.Len() != 2 || txs[0].Nonce() != 0 || txs[1].Nonce() != 1 {
		t.Fatalf("expected window-0 block [0 1], got %v", nonces(txs))
	}
	if got := len(assembler.current); got != 1 || assembler.current[0].Nonce() != 2 {
		t.Fatalf("expected only tx2 seeded into the next window (tx3 re-deferred), got %v", nonces(types.Transactions(assembler.current)))
	}
	if got := builder.pending.len(); got != 1 {
		t.Fatalf("expected RAW-clean tx3 re-deferred to pending, got %d", got)
	}
}

func nonces(txs types.Transactions) []uint64 {
	out := make([]uint64, txs.Len())
	for i := 0; i < txs.Len(); i++ {
		out[i] = txs[i].Nonce()
	}
	return out
}

// TestVeryBadBuilderMaxAgeFlushKeepsPerBlockShape checks that the max-age flush
// packs the pending queue the way drainFiller does, one block at a time: bad-pack
// first (RAW chains grouped), then gas-fit top-off, then the next block. Young
// pending entries take part in the flush like the stale ones, so they can top
// off a block sealed on account of a stale transaction.
//
// Batch 1: tx0 writes a, tx1 reads a -> [tx0,tx1] full; tx2 writes c, tx3 writes d
// (independent), tx4 reads c (conflicts tx2, non-adjacent) -> all deferred. Batch 2:
// tx5 writes e, tx6 writes f -> deferred, young. Boundary 2 (L=2, cutoff 1):
// [tx0,tx1] seals naturally when the top-off overflows it; bad-packing then seeds
// tx2, skips tx3 and pulls tx4 -> [tx2,tx4] seals naturally when tx3 overflows
// it; tx3 seeds the next block and the young tx5 tops it off, so [tx3,tx5] seals
// naturally when tx6 overflows it; tx6 seeds the last block, which stays open
// (nothing stale is left). A gas-fit fill would instead produce [tx2,tx3].
func TestVeryBadBuilderMaxAgeFlushKeepsPerBlockShape(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 42_000}) // two 21k txs per block
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{
		metadataBySeq: map[uint64]TxMetadata{
			0: {WriteSet: AccessSet{"a": {}}},
			1: {ReadSet: AccessSet{"a": {}}},
			2: {WriteSet: AccessSet{"c": {}}},
			3: {WriteSet: AccessSet{"d": {}}},
			4: {ReadSet: AccessSet{"c": {}}},
			5: {WriteSet: AccessSet{"e": {}}},
			6: {WriteSet: AccessSet{"f": {}}},
		},
	}
	builder := newTestTxnBatchBuilder(policy, assembler, 2)

	for seq := uint64(0); seq < 5; seq++ {
		if _, err := builder.ProcessTx(veryBadTx(seq), 1, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	out, err := builder.EndTxnBatch(1)
	if err != nil {
		t.Fatalf("end batch 1: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("expected no emission at boundary 1 (cutoff 0), got %d", len(out))
	}
	for seq := uint64(5); seq < 7; seq++ {
		if _, err := builder.ProcessTx(veryBadTx(seq), 2, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	if got := builder.pending.len(); got != 5 {
		t.Fatalf("expected tx2..tx6 pending, got %d", got)
	}

	out, err = builder.EndTxnBatch(2)
	if err != nil {
		t.Fatalf("end batch 2: %v", err)
	}
	if len(out) != 3 {
		t.Fatalf("expected [0 1], [2 4], [3 5], got %d blocks", len(out))
	}
	want := [][]uint64{{0, 1}, {2, 4}, {3, 5}}
	for i, w := range want {
		if got := nonces(out[i].Block.Transactions()); !slices.Equal(got, w) {
			t.Fatalf("block %d: expected %v, got %v", i, w, got)
		}
		if out[i].Forced {
			t.Fatalf("block %d: expected a natural emission (each overflowed on the next pending tx)", i)
		}
	}
	if out[1].Packed == nil {
		t.Fatalf("expected packed block metadata on the bad-packed block")
	} else if out[1].Packed.LongestChain != 2 {
		t.Fatalf("expected bad-packed block RAW depth 2 (tx2->tx4), got %d", out[1].Packed.LongestChain)
	}
	if got := nonces(types.Transactions(assembler.current)); !slices.Equal(got, []uint64{6}) {
		t.Fatalf("expected the last young tx (6) seeding the open block, got %v", got)
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending empty, got %d", got)
	}
}

// TestVeryBadBuilderLookaheadBoundaryKeepsToppedOffBlockOpen is the original
// barrier behavior for a filler policy, kept under EmissionLookahead: at the
// L-th boundary the pre-emit top-off pulls every deferred RAW-clean tx into the
// open block, which is left open (under-filled) for the next batch instead of
// being sealed. Compare TestVeryBadBuilderPreEmitFillTopsOffOpenBlockAtBoundary.
func TestVeryBadBuilderLookaheadBoundaryKeepsToppedOffBlockOpen(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 200_000})
	if err != nil {
		t.Fatalf("new very_bad policy: %v", err)
	}
	assembler := &fakeAssembler{}
	builder := newTestTxnBatchBuilder(policy, assembler, 2)
	if err := builder.SetEmissionMode(EmissionLookahead); err != nil {
		t.Fatalf("set emission mode: %v", err)
	}

	for seq := uint64(0); seq < 3; seq++ { // tx0 admitted; tx1, tx2 RAW-clean -> pending
		if _, err := builder.ProcessTx(veryBadTx(seq), 1, seq); err != nil {
			t.Fatalf("process tx %d: %v", seq, err)
		}
	}
	if out, err := builder.EndTxnBatch(1); err != nil || len(out) != 0 {
		t.Fatalf("end batch 1: out=%d err=%v", len(out), err)
	}
	if _, err := builder.ProcessTx(veryBadTx(3), 2, 3); err != nil { // RAW-clean -> pending
		t.Fatalf("process tx 3: %v", err)
	}
	if got := builder.pending.len(); got != 3 {
		t.Fatalf("expected 3 deferred RAW-clean txs in pending, got %d", got)
	}

	out, err := builder.EndTxnBatch(2)
	if err != nil {
		t.Fatalf("end batch 2: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("expected no emission at the barrier (under-filled tail kept open), got %d", len(out))
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending drained by the top-off, got %d", got)
	}
	if got := nonces(types.Transactions(assembler.current)); !slices.Equal(got, []uint64{0, 1, 2, 3}) {
		t.Fatalf("expected all four txs topped off into the open block in source order, got %v", got)
	}
}
