package repack

import (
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
// at the lookahead boundary the pre-emit top-off pulls them into the open block
// (so it is not sealed under-filled), draining pending. With ample gas all of them
// fit one block, which — being under-filled — is kept OPEN for the next batch to
// keep filling (mirroring the non-filler boundary drain), so nothing is emitted.
func TestVeryBadBuilderPreEmitFillTopsOffOpenBlockAtBoundary(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 1_000_000})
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

	// Lookahead boundary: top off the open block from pending (all 4 * 21k fit one
	// 1M-gas block), draining pending. The block is under-filled, so it is left open
	// for the next batch rather than sealed — no emission at the boundary.
	out, err := builder.EndTxnBatch(2)
	if err != nil {
		t.Fatalf("end batch 2: %v", err)
	}
	if len(out) != 0 {
		t.Fatalf("expected no emission at boundary (under-filled tail kept open), got %d", len(out))
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending drained by the top-off, got %d", got)
	}
	cur := types.Transactions(assembler.current)
	if cur.Len() != 4 {
		t.Fatalf("expected all 4 txs topped off into the open block, got %d", cur.Len())
	}
	for i := 0; i < cur.Len(); i++ {
		if cur[i].Nonce() != uint64(i) {
			t.Fatalf("expected source order at index %d, got nonce %d", i, cur[i].Nonce())
		}
	}
}

// TestVeryBadBuilderPreEmitFillExhaustsPendingAtBoundary checks the overflow path
// at a lookahead boundary: the top-off fills the current block to capacity and
// emits it, then cascades the overflow into a fresh block. The whole window's
// pending is exhausted (across as many blocks as it needs) rather than one block
// being emitted and the overflow stranded in pending. The final under-filled block
// is left open for the next batch (it is not sealed at the boundary).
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

	// Lookahead boundary (lookahead=1): top off tx1 (block full at tx0+tx1), then
	// tx2 overflows -> emit [tx0,tx1] and cascade tx2 into a fresh block. That tail
	// block is under-filled, so it is left open for the next batch, not sealed.
	out, err := builder.EndTxnBatch(1)
	if err != nil {
		t.Fatalf("end batch 1: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected one full block emitted as the window drains, got %d", len(out))
	}
	first := out[0].Block.Transactions()
	if first.Len() != 2 || first[0].Nonce() != 0 || first[1].Nonce() != 1 {
		t.Fatalf("expected emitted full block [0 1], got %v", nonces(first))
	}
	if got := builder.pending.len(); got != 0 {
		t.Fatalf("expected pending exhausted at boundary, got %d", got)
	}
	if got := len(assembler.current); got != 1 || assembler.current[0].Nonce() != 2 {
		t.Fatalf("expected overflow tx2 cascaded into the open tail block, got %v", nonces(types.Transactions(assembler.current)))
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
	builder := newTestTxnBatchBuilder(policy, assembler, 100) // large lookahead: no boundary drain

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
// path (untested by the lookahead-based tests above): the pre-emit fill must top
// off the window's open block from pending before the per-batch force-emit, so the
// emitted block holds all txns rather than a singleton.
func TestVeryBadPerBatchEmissionTopsOffBeforeForceEmit(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{GasLimit: 1_000_000})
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
