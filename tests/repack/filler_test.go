package repack

import (
	"cmp"
	"encoding/csv"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

// fakeFillerSource is a FillerSource for the builder tests: fillers are handed
// out in add order, at most one outstanding filler per sender at a time, and a
// declined filler goes back into its add position. It identifies fillers by
// transaction pointer, never by hash or nonce: a replica filler shares both
// with its original.
type fakeFillerSource struct {
	entries     []Filler
	order       map[*types.Transaction]int
	outstanding map[common.Address]bool
}

func newFakeFillerSource() *fakeFillerSource {
	return &fakeFillerSource{order: make(map[*types.Transaction]int), outstanding: make(map[common.Address]bool)}
}

func (s *fakeFillerSource) add(tx *types.Transaction, sender common.Address) {
	s.order[tx] = len(s.order)
	s.entries = append(s.entries, Filler{Tx: tx, Sender: sender})
}

func (s *fakeFillerSource) Next() (Filler, bool) {
	for i, f := range s.entries {
		if s.outstanding[f.Sender] {
			continue
		}
		s.entries = slices.Delete(s.entries, i, i+1)
		s.outstanding[f.Sender] = true
		return f, true
	}
	return Filler{}, false
}

func (s *fakeFillerSource) Placed(f Filler) { delete(s.outstanding, f.Sender) }

func (s *fakeFillerSource) Declined(f Filler) {
	delete(s.outstanding, f.Sender)
	s.entries = append(s.entries, f)
	slices.SortFunc(s.entries, func(a, b Filler) int { return cmp.Compare(s.order[a.Tx], s.order[b.Tx]) })
}

func (s *fakeFillerSource) len() int { return len(s.entries) }

// stored returns the filler the source currently holds for tx, as the builder
// last handed it back (so with the sequence the builder stamped, if any).
func (s *fakeFillerSource) stored(tx *types.Transaction) (Filler, bool) {
	for _, f := range s.entries {
		if f.Tx == tx {
			return f, true
		}
	}
	return Filler{}, false
}

// fillerHarness wires a builder to the fake assembler and a fake filler source.
// Fillers are stamped with a sequence on their first offer, in offer order from
// the builder's counter, so a test predicts a filler's sequence from the stream
// transactions fed before the fill: after s0 the first filler offered is s0+1.
type fillerHarness struct {
	t         *testing.T
	builder   *TxnBatchBuilder
	assembler *fakeAssembler
	source    *fakeFillerSource
	emitted   []*EmittedBlock
}

func newFillerHarness(t *testing.T, policy Policy, maxAge uint) *fillerHarness {
	t.Helper()
	assembler := &fakeAssembler{senderBySeq: make(map[uint64]common.Address), senderByTx: make(map[*types.Transaction]common.Address)}
	builder := NewTxnBatchBuilder(policy, assembler, maxAge)
	source := newFakeFillerSource()
	builder.SetFillerSource(source)
	return &fillerHarness{t: t, builder: builder, assembler: assembler, source: source}
}

// addFiller adds tx to the source under sender. The fake assembler derives
// senders from sequences, so the filler's sender is pinned by transaction too,
// as the builder checks it on every observation.
func (h *fillerHarness) addFiller(tx *types.Transaction, sender common.Address) *types.Transaction {
	h.t.Helper()
	h.assembler.senderByTx[tx] = sender
	h.source.add(tx, sender)
	return tx
}

// addFillers adds n fillers with distinct senders and nonces 1000, 1001, ...
func (h *fillerHarness) addFillers(n int) []*types.Transaction {
	h.t.Helper()
	txs := make([]*types.Transaction, n)
	for i := range txs {
		txs[i] = h.addFiller(newTestTx(uint64(1000+i)), common.BigToAddress(big.NewInt(int64(0xf000+i))))
	}
	return txs
}

// process feeds a stream tx and returns the sequence the builder assigned it.
func (h *fillerHarness) process(tx *types.Transaction, batchID uint64, index int) uint64 {
	h.t.Helper()
	seq := h.builder.nextSequence
	out, err := h.builder.ProcessTx(tx, batchID, index)
	if err != nil {
		h.t.Fatalf("process tx: %v", err)
	}
	h.emitted = append(h.emitted, out...)
	return seq
}

func (h *fillerHarness) endBatch(batchID uint64) []*EmittedBlock {
	h.t.Helper()
	out, err := h.builder.EndTxnBatch(batchID)
	if err != nil {
		h.t.Fatalf("end batch %d: %v", batchID, err)
	}
	h.emitted = append(h.emitted, out...)
	return out
}

func (h *fillerHarness) finish() []*EmittedBlock {
	h.t.Helper()
	out, err := h.builder.Finish()
	if err != nil {
		h.t.Fatalf("finish: %v", err)
	}
	h.emitted = append(h.emitted, out...)
	return out
}

// observations is the total number of observations the fake assembler saw.
func (h *fillerHarness) observations() int {
	n := 0
	for _, c := range h.assembler.observeCount {
		n += c
	}
	return n
}

// blockSeqs is a packed block's sequences in packed order.
func blockSeqs(eb *EmittedBlock) []uint64 {
	out := make([]uint64, len(eb.Packed.Txs))
	for i, pt := range eb.Packed.Txs {
		out[i] = pt.Candidate.Sequence
	}
	return out
}

func fillerSeqs(eb *EmittedBlock) []uint64 {
	var out []uint64
	for _, pt := range eb.Packed.Txs {
		if pt.Candidate.IsFiller() {
			out = append(out, pt.Candidate.Sequence)
		}
	}
	return out
}

// TestFillTopsOffForcedBlock: a force-emit pulls from the source into the open
// block; placed fillers join it in source order, are consumed, carry a sequence
// from the builder's counter, the filler batch sentinel and the filler mark, and the
// block is sealed by ForceEmitCurrent as forced.
func TestFillTopsOffForcedBlock(t *testing.T) {
	policy := newScriptedPolicy()
	h := newFillerHarness(t, policy, 8)
	s0 := h.process(newTestTx(0), 7, 0)
	h.addFillers(2)
	fillers := []uint64{s0 + 1, s0 + 2}

	out := h.finish()
	if len(out) != 1 || !out[0].Forced {
		t.Fatalf("expected one forced block, got %d", len(out))
	}
	if got, want := blockSeqs(out[0]), []uint64{s0, fillers[0], fillers[1]}; !slices.Equal(got, want) {
		t.Fatalf("block sequences: got %v want %v", got, want)
	}
	if got := fillerSeqs(out[0]); !slices.Equal(got, fillers) {
		t.Fatalf("filler sequences: got %v want %v", got, fillers)
	}
	for _, pt := range out[0].Packed.Txs {
		want := uint64(7)
		if pt.Candidate.IsFiller() {
			want = fillerBatchID
		}
		if pt.Candidate.BatchID != want {
			t.Fatalf("seq %d: batch ID %d, want %d", pt.Candidate.Sequence, pt.Candidate.BatchID, want)
		}
	}
	for _, seq := range fillers {
		if got := h.assembler.observedBatch[seq]; !slices.Equal(got, []uint64{fillerBatchID}) {
			t.Fatalf("filler %d observed with batch IDs %v, want the sentinel", seq, got)
		}
	}
	if h.source.len() != 0 || h.builder.pending.len() != 0 {
		t.Fatalf("source %d pending %d, want both empty", h.source.len(), h.builder.pending.len())
	}
	if policy.forceEmit != 1 {
		t.Fatalf("expected the block sealed by one ForceEmitCurrent, got %d", policy.forceEmit)
	}
	if h.builder.nextSequence != s0+3 {
		t.Fatalf("next sequence %d, want the counter advanced past both fillers (%d)", h.builder.nextSequence, s0+3)
	}
}

// TestFillDeclinedFillerStaysForNextForcedBlock: a declined filler goes back to
// the source with the sequence it was stamped with, and is offered to the next
// forced block. It also covers the max-age flush path and shows fillers do not
// age: under maxage-all a filler include never makes the block stale.
func TestFillDeclinedFillerStaysForNextForcedBlock(t *testing.T) {
	policy := newScriptedPolicy()
	h := newFillerHarness(t, policy, 1)
	if err := h.builder.SetEmissionMode(EmissionMaxAgeAll); err != nil {
		t.Fatal(err)
	}
	tx := h.addFillers(1)[0]
	s0 := h.process(newTestTx(0), 1, 0)
	filler := s0 + 1
	policy.deferOnce[filler] = true

	out := h.endBatch(1)
	if len(out) != 1 || !out[0].Forced || !slices.Equal(blockSeqs(out[0]), []uint64{s0}) {
		t.Fatalf("batch 1: expected forced block [%d], got %d blocks", s0, len(out))
	}
	if h.source.len() != 1 {
		t.Fatalf("declined filler was not handed back to the source")
	}
	if stored, ok := h.source.stored(tx); !ok || !stored.hasSequence || stored.sequence != filler {
		t.Fatalf("handed-back filler %+v, want sequence %d carried", stored, filler)
	}
	if h.builder.pending.len() != 0 {
		t.Fatalf("a declined filler must not enter pending")
	}

	s1 := h.process(newTestTx(1), 2, 0)
	out = h.endBatch(2)
	if len(out) != 1 || !slices.Equal(blockSeqs(out[0]), []uint64{s1, filler}) {
		t.Fatalf("batch 2: expected block [%d %d], got %v", s1, filler, out)
	}
	if got := out[0].Packed.Txs[1].Candidate.BatchID; got != fillerBatchID {
		t.Fatalf("filler batch ID %d, want the sentinel", got)
	}
	if got := h.assembler.observedBatch[filler]; !slices.Equal(got, []uint64{fillerBatchID, fillerBatchID}) {
		t.Fatalf("filler observed with batch IDs %v, want the sentinel twice", got)
	}
	if h.source.len() != 0 {
		t.Fatalf("placed filler still in the source")
	}
	// Nothing is open and nothing is stale afterwards.
	if out := h.endBatch(3); len(out) != 0 {
		t.Fatalf("unexpected emission at an idle boundary: %d", len(out))
	}
}

// TestFillStopsWhenPolicySealsBlock: a policy emission during the fill is the
// forced emission. The filler that triggered it goes back to the source, the
// fresh block is left empty, no further filler is pulled, and ForceEmitCurrent
// is never called.
func TestFillStopsWhenPolicySealsBlock(t *testing.T) {
	policy := newScriptedPolicy()
	policy.flushEvery = 2
	h := newFillerHarness(t, policy, 8)
	s0 := h.process(newTestTx(0), 1, 0)
	txs := h.addFillers(3)

	out := h.finish()
	if len(out) != 1 {
		t.Fatalf("expected one block, got %d", len(out))
	}
	if !out[0].Forced {
		t.Fatalf("a block sealed during the fill must be recorded as forced")
	}
	if got, want := blockSeqs(out[0]), []uint64{s0, s0 + 1}; !slices.Equal(got, want) {
		t.Fatalf("block sequences: got %v want %v", got, want)
	}
	if policy.forceEmit != 0 {
		t.Fatalf("ForceEmitCurrent called %d times; the policy seal already emitted the block", policy.forceEmit)
	}
	if len(h.assembler.current) != 0 || len(policy.current) != 0 {
		t.Fatalf("the fill touched the fresh block")
	}
	if h.source.len() != 2 {
		t.Fatalf("source has %d entries, want the triggering filler and the unoffered one", h.source.len())
	}
	if _, ok := h.source.stored(txs[2]); !ok || h.observations() != 3 {
		t.Fatalf("a filler was pulled after the seal")
	}
	// The trigger goes back with its sequence and is first in line next time.
	if trigger, ok := h.source.stored(txs[1]); !ok || !trigger.hasSequence || trigger.sequence != s0+2 || h.source.entries[0].Tx != txs[1] {
		t.Fatalf("expected the triggering filler (seq %d) at the head of the source, got %+v", s0+2, h.source.entries)
	}
}

// TestFillSkipsEmptyBlock: no filler-only blocks, and an unused source is never
// even asked.
func TestFillSkipsEmptyBlock(t *testing.T) {
	h := newFillerHarness(t, newScriptedPolicy(), 1)
	if err := h.builder.SetEmissionMode(EmissionMaxAgeAll); err != nil {
		t.Fatal(err)
	}
	// The fake header limit is 0 until something is included, which would make
	// skipFiller reject every filler and hide a missing emptiness guard. Give the
	// header room so only the guard stands between the source and the empty block.
	h.assembler.limits = []uint64{1_000_000}
	txs := h.addFillers(2)
	if out := h.endBatch(1); len(out) != 0 {
		t.Fatalf("empty block emitted %d blocks at a boundary", len(out))
	}
	if out, err := h.builder.forceEmitCurrentBlock(); err != nil || out != nil {
		t.Fatalf("force-emit of an empty block: block %v err %v", out, err)
	}
	if out := h.finish(); len(out) != 0 {
		t.Fatalf("empty block emitted %d blocks at finish", len(out))
	}
	if h.source.len() != 2 || h.observations() != 0 {
		t.Fatalf("source changed (%d) or a filler was observed (%d) against an empty block", h.source.len(), h.observations())
	}
	for _, tx := range txs {
		if f, _ := h.source.stored(tx); f.hasSequence {
			t.Fatalf("a filler was pulled from the source for an empty block")
		}
	}
}

// TestFillKeepsFillersOutOfPendingCaptureAndTxLog checks invariant 2's
// "never pending, never captured, never in the tx log".
func TestFillKeepsFillersOutOfPendingCaptureAndTxLog(t *testing.T) {
	dir := t.TempDir()
	policy := newScriptedPolicy()
	h := newFillerHarness(t, policy, 8)
	capturePath := filepath.Join(dir, "capture.gob")
	capture, err := NewCaptureWriter(capturePath)
	if err != nil {
		t.Fatal(err)
	}
	h.builder.SetCapture(capture)
	txLog, err := NewTxLogCSVWriter(filepath.Join(dir, "txlog.csv"))
	if err != nil {
		t.Fatal(err)
	}
	sb := NewSummaryBuilder("scripted", Constraints{Workers: 1, GasLimit: policy.gasLimit})
	sb.SetTxLogWriter(txLog)

	h.addFillers(3)
	h.process(newTestTx(0), 4, 0)
	s1 := h.process(newTestTx(1), 4, 1)
	fillers := []uint64{s1 + 1, s1 + 2, s1 + 3}
	policy.deferAlways[fillers[1]] = true
	if h.builder.pending.len() != 0 {
		t.Fatalf("unexpected pending entries")
	}
	for _, eb := range h.finish() {
		if err := sb.ObserveEmittedBlock(*eb.Packed, eb.Block, eb.Forced); err != nil {
			t.Fatal(err)
		}
	}
	if h.builder.pending.len() != 0 {
		t.Fatalf("a filler entered pending")
	}
	if h.source.len() != 1 {
		t.Fatalf("source %d, want the one declined filler", h.source.len())
	}
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	if err := txLog.Close(); err != nil {
		t.Fatal(err)
	}

	events, err := ReadCaptureStream(capturePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("captured %d candidates, want the 2 stream transactions only", len(events))
	}
	for _, ev := range events {
		if slices.Contains(fillers, ev.Candidate.Sequence) {
			t.Fatalf("filler %d was captured", ev.Candidate.Sequence)
		}
	}

	summary := sb.Summary()
	if summary.PackedTxCount != 4 || summary.PackedFillerTxCount != 2 {
		t.Fatalf("packed %d filler %d, want 4 and 2", summary.PackedTxCount, summary.PackedFillerTxCount)
	}
	f, err := os.Open(filepath.Join(dir, "txlog.csv"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := len(rows)-1, summary.PackedTxCount-summary.PackedFillerTxCount; got != want {
		t.Fatalf("tx log has %d rows, want packed minus fillers = %d", got, want)
	}
}

// TestFillerSourceIsNotAgedOrEvicted: the per-batch TTL eviction and the
// max-age rule read the pending queue only; a filler declined at every fill is
// offered once per forced block and never dropped.
func TestFillerSourceIsNotAgedOrEvicted(t *testing.T) {
	policy := newScriptedPolicy()
	h := newFillerHarness(t, policy, 1)
	h.builder.SetPerBatchEmission(1)
	dropped := 0
	h.builder.SetOnDrop(func(common.Address, uint64) { dropped++ })
	h.addFillers(1)
	filler := uint64(1) // stamped at the first fill, after stream sequence 0
	policy.deferAlways[filler] = true

	for batch := uint64(0); batch < 5; batch++ {
		h.process(newTestTx(batch), batch, 0)
		if out := h.endBatch(batch); len(out) != 1 || len(fillerSeqs(out[0])) != 0 {
			t.Fatalf("batch %d: expected one filler-free block", batch)
		}
	}
	// Idle batches: no stream tx, so no fill, and the TTL cutoff moves well past
	// every batch the filler was ever offered in.
	for batch := uint64(5); batch < 10; batch++ {
		if out := h.endBatch(batch); len(out) != 0 {
			t.Fatalf("idle batch %d emitted %d blocks", batch, len(out))
		}
	}
	if h.source.len() != 1 || dropped != 0 {
		t.Fatalf("source %d, drops %d: the filler was evicted", h.source.len(), dropped)
	}
	if got := h.assembler.observeCount[filler]; got != 5 {
		t.Fatalf("filler offered %d times, want once per forced block (5)", got)
	}
	if h.builder.hasStale(1_000_000, scopeAll) {
		t.Fatalf("an idle filler reads as stale")
	}
}

// TestFillPreservesPerSenderOrder: a declined filler is handed back only after
// the fill, so the source (which keeps one outstanding filler per sender) does
// not offer a same-sender sibling to the same block; placing the earlier one
// promotes the sibling within the fill; and a stuck filler never holds back a
// stream transaction from the same sender.
func TestFillPreservesPerSenderOrder(t *testing.T) {
	senderX := common.HexToAddress("0xabc")
	policy := newScriptedPolicy()
	h := newFillerHarness(t, policy, 8)
	h.addFiller(newTestTx(1000), senderX)
	behind := h.addFiller(newTestTx(1001), senderX)

	// A stream transaction from the same sender is unaffected by the stuck filler.
	s0 := h.builder.nextSequence
	h.assembler.senderBySeq[s0] = senderX
	h.process(newTestTx(0), 1, 0)
	if h.builder.pending.len() != 0 {
		t.Fatalf("stream tx from the filler's sender was held back")
	}
	stuck := s0 + 1
	policy.deferOnce[stuck] = true
	if err := h.builder.SetEmissionMode(EmissionMaxAgeAll); err != nil {
		t.Fatal(err)
	}
	out, err := h.builder.forceEmitCurrentBlock()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(blockSeqs(out), []uint64{s0}) {
		t.Fatalf("first block %v, want only the stream tx", blockSeqs(out))
	}
	if f, _ := h.source.stored(behind); f.hasSequence || h.observations() != 2 {
		t.Fatalf("a later same-sender filler was offered ahead of the stuck one")
	}

	s1 := h.process(newTestTx(1), 2, 0)
	out, err = h.builder.forceEmitCurrentBlock()
	if err != nil {
		t.Fatal(err)
	}
	// Placing the first promotes the second into the same fill.
	if got, want := blockSeqs(out), []uint64{s1, stuck, s1 + 1}; !slices.Equal(got, want) {
		t.Fatalf("second block %v, want %v", got, want)
	}
}

// TestFillSkipsDuplicateHash: a replica shares its original's hash, and a block
// must not hold one hash twice. The replica is skipped unobserved while its
// original is in the open block, and placed into a later block.
func TestFillSkipsDuplicateHash(t *testing.T) {
	h := newFillerHarness(t, newScriptedPolicy(), 8)
	original := newTestTx(5)
	h.addFiller(newTestTx(5), common.HexToAddress("0xabc"))
	h.addFillers(1)
	if newTestTx(5).Hash() != original.Hash() {
		t.Fatal("test setup: the replica must share its original's hash")
	}

	s0 := h.process(original, 1, 0)
	replica, other := s0+1, s0+2
	out, err := h.builder.forceEmitCurrentBlock()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := blockSeqs(out), []uint64{s0, other}; !slices.Equal(got, want) {
		t.Fatalf("first block %v, want %v (replica skipped)", got, want)
	}
	if h.assembler.observeCount[replica] != 0 {
		t.Fatalf("a duplicate-hash filler was observed")
	}

	s1 := h.process(newTestTx(6), 2, 0)
	out, err = h.builder.forceEmitCurrentBlock()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := blockSeqs(out), []uint64{s1, replica}; !slices.Equal(got, want) {
		t.Fatalf("second block %v, want %v", got, want)
	}
	// Two fillers with one hash never share a block either.
	h.addFiller(newTestTx(7), common.HexToAddress("0xa1"))
	h.addFiller(newTestTx(7), common.HexToAddress("0xa2"))
	s2 := h.process(newTestTx(8), 3, 0)
	twinA, twinB := s2+1, s2+2
	out, err = h.builder.forceEmitCurrentBlock()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := blockSeqs(out), []uint64{s2, twinA}; !slices.Equal(got, want) {
		t.Fatalf("third block %v, want %v", got, want)
	}
	if h.source.len() != 1 || h.assembler.observeCount[twinB] != 0 {
		t.Fatalf("the second twin was offered to the block holding the first")
	}
}

// TestFillLeavesFitToThePolicy: the builder applies no gas rule to fillers. An
// oversized filler is observed and offered like any stream transaction; a
// policy that admits it widens the block through the builder's usual
// singleton widening, and a policy that cannot host it seals or declines, in
// which case the filler goes back to the source unchanged.
func TestFillLeavesFitToThePolicy(t *testing.T) {
	t.Run("policy admits and widens", func(t *testing.T) {
		policy := newScriptedPolicy() // admits everything; gas limit 1_000_000
		h := newFillerHarness(t, policy, 8)
		oversized := types.NewTransaction(2000, common.HexToAddress("0x1"), nil, policy.gasLimit+1, nil, nil)
		h.addFiller(oversized, common.HexToAddress("0xdef"))
		s0 := h.process(newTestTx(0), 1, 0)
		filler := s0 + 1
		out := h.finish()
		if len(out) != 1 || !slices.Equal(blockSeqs(out[0]), []uint64{s0, filler}) {
			t.Fatalf("block %v, want [%d %d]", out, s0, filler)
		}
		if h.assembler.observeCount[filler] != 1 || policy.seen[filler] != 1 {
			t.Fatalf("oversized filler must be observed and offered once")
		}
		// The same widening a stream transaction of that size gets.
		if want := (policy.gasLimit + 1 + 1 + validationGasPerTx) * policy.workers; h.assembler.CurrentBlockGasLimit() != want {
			t.Fatalf("header gas limit %d, want widened to %d", h.assembler.CurrentBlockGasLimit(), want)
		}
		if h.source.len() != 0 {
			t.Fatalf("placed filler still in the source")
		}
	})
	t.Run("policy seals on no-fit", func(t *testing.T) {
		// sequential_fill on a non-empty block seals when a candidate exceeds
		// the remaining gas; the filler goes back to the source unchanged.
		policy, err := NewSequentialFillPolicy(Constraints{Workers: 1, GasLimit: 70_000, LookaheadBatches: 8})
		if err != nil {
			t.Fatal(err)
		}
		h := newFillerHarness(t, policy, 8)
		big := types.NewTransaction(2000, common.HexToAddress("0x1"), nil, 100_000, nil, nil)
		h.addFiller(big, common.HexToAddress("0xdef"))
		s0 := h.process(newTestTx(0), 1, 0)
		out := h.finish()
		if len(out) != 1 || !out[0].Forced || !slices.Equal(blockSeqs(out[0]), []uint64{s0}) {
			t.Fatalf("expected the block sealed with only the stream tx, got %v", out)
		}
		if h.source.len() != 1 || h.assembler.observeCount[s0+1] != 1 {
			t.Fatalf("the unplaceable filler must be observed once and handed back, source %d", h.source.len())
		}
		if got := h.builder.fill; got.offers != 1 || got.placed != 0 || !got.sealed {
			t.Fatalf("fill stats %+v", got)
		}
	})
}

// TestFillSenderMismatchFailsTheRun: the sender the source gives is checked
// against the observed sender on every observation.
func TestFillSenderMismatchFailsTheRun(t *testing.T) {
	h := newFillerHarness(t, newScriptedPolicy(), 8)
	tx := h.addFiller(newTestTx(1000), common.HexToAddress("0xabc"))
	h.assembler.senderByTx[tx] = common.HexToAddress("0xdef")
	h.process(newTestTx(0), 1, 0)
	if _, err := h.builder.Finish(); err == nil || !strings.Contains(err.Error(), "sender") {
		t.Fatalf("expected a sender mismatch error, got %v", err)
	}
}

// repeatingFillerSource violates the FillerSource contract: it hands the same
// filler out again while it is still outstanding, and as the unstamped value
// (the worst case: a sequence-keyed check would stamp it afresh each time).
type repeatingFillerSource struct{ filler Filler }

func (s *repeatingFillerSource) Next() (Filler, bool) { return s.filler, true }
func (s *repeatingFillerSource) Placed(Filler)        {}
func (s *repeatingFillerSource) Declined(Filler)      {}

// TestFillRejectsDoubleOfferWithinOneFill: the builder enforces the outstanding
// rule for the fill it runs, so a source that re-hands a filler before it is
// returned fails the run instead of re-offering it to the same block.
func TestFillRejectsDoubleOfferWithinOneFill(t *testing.T) {
	policy := newScriptedPolicy()
	h := newFillerHarness(t, policy, 8)
	tx := newTestTx(1000)
	h.assembler.senderByTx[tx] = common.HexToAddress("0xabc")
	src := &repeatingFillerSource{filler: Filler{Tx: tx, Sender: common.HexToAddress("0xabc")}}
	h.builder.SetFillerSource(src)
	s0 := h.process(newTestTx(0), 1, 0)
	policy.deferAlways[s0+1] = true // a compliant source would move on; this one repeats
	_, err := h.builder.Finish()
	if err == nil || !strings.Contains(err.Error(), "twice in one fill") {
		t.Fatalf("expected a double-offer error, got %v", err)
	}
	// The stream tx and one filler observation: the repeat is rejected before it
	// is observed or stamped.
	if got := h.observations(); got != 2 {
		t.Fatalf("%d observations, want 2 (the repeat must be rejected before observation)", got)
	}
	if h.builder.nextSequence != s0+2 {
		t.Fatalf("next sequence %d, want %d: the repeat must not consume a sequence", h.builder.nextSequence, s0+2)
	}
}

// TestFillAtLookaheadBarrierAndPerBatch covers the remaining force-emit paths
// for a policy that is not a PendingBeforeEmitFiller.
func TestFillAtLookaheadBarrierAndPerBatch(t *testing.T) {
	t.Run("lookahead barrier", func(t *testing.T) {
		h := newFillerHarness(t, newScriptedPolicy(), 1)
		if err := h.builder.SetEmissionMode(EmissionLookahead); err != nil {
			t.Fatal(err)
		}
		h.addFillers(1)
		s0 := h.process(newTestTx(0), 1, 0)
		out := h.endBatch(1)
		if len(out) != 1 || !slices.Equal(blockSeqs(out[0]), []uint64{s0, s0 + 1}) {
			t.Fatalf("barrier block: %v", out)
		}
	})
	t.Run("per batch", func(t *testing.T) {
		h := newFillerHarness(t, newScriptedPolicy(), 1)
		h.builder.SetPerBatchEmission(100)
		h.addFillers(1)
		s0 := h.process(newTestTx(0), 0, 0)
		out := h.endBatch(0)
		if len(out) != 1 || !slices.Equal(blockSeqs(out[0]), []uint64{s0, s0 + 1}) {
			t.Fatalf("per-batch block: %v", out)
		}
	})
}

// TestFillUsesRetryEntryPointForFillerPolicies: a PendingBeforeEmitFiller policy
// is offered fillers through RetryPushCandidate, at Finish; its lookahead barrier
// runs drainFillerPending, which never force-emits, so it does not fill there.
func TestFillUsesRetryEntryPointForFillerPolicies(t *testing.T) {
	policy := retryScriptedPolicy{newScriptedPolicy()}
	h := newFillerHarness(t, policy, 1)
	if err := h.builder.SetEmissionMode(EmissionLookahead); err != nil {
		t.Fatal(err)
	}
	h.addFillers(1)
	s0 := h.process(newTestTx(0), 1, 0)
	filler := s0 + 1
	if out := h.endBatch(1); len(out) != 0 {
		t.Fatalf("filler-policy barrier emitted %d blocks", len(out))
	}
	if h.observations() != 1 {
		t.Fatalf("the filler-policy barrier must not fill")
	}
	out := h.finish()
	if len(out) != 1 || !slices.Equal(blockSeqs(out[0]), []uint64{s0, filler}) {
		t.Fatalf("finish block: %v", out)
	}
	if !slices.Equal(policy.retryCalls, []uint64{filler}) {
		t.Fatalf("RetryPushCandidate calls %v, want [%d]", policy.retryCalls, filler)
	}
}

// TestFillAddsNoPendingReplay: the fill step never re-offers pending. A pending
// transaction that the block keeps declining (it is admitted only into an empty
// block) is observed exactly as often with a source as without, and the blocks
// come out the same. A replay inside the fill would observe it once more.
func TestFillAddsNoPendingReplay(t *testing.T) {
	run := func(withSource bool) (int, [][]uint64) {
		policy := newScriptedPolicy()
		h := newFillerHarness(t, policy, 8)
		if !withSource {
			h.builder.SetFillerSource(nil)
		}
		policy.deferWhileNonEmpty[1] = true
		h.process(newTestTx(0), 1, 0)
		h.process(newTestTx(1), 1, 1) // declined by the non-empty block: pending
		if withSource {
			h.addFillers(1)
			policy.deferAlways[2] = true
		}
		var blocks [][]uint64
		for _, eb := range h.finish() {
			blocks = append(blocks, blockSeqs(eb))
		}
		return h.assembler.observeCount[1], blocks
	}
	without, blocksWithout := run(false)
	with, blocksWith := run(true)
	if without != 2 || with != without {
		t.Fatalf("pending tx observed %d times with a source, %d without; want 2 both (arrival, then the fresh block)", with, without)
	}
	want := [][]uint64{{0}, {1}}
	for name, got := range map[string][][]uint64{"without source": blocksWithout, "with source": blocksWith} {
		if len(got) != 2 || !slices.Equal(got[0], want[0]) || !slices.Equal(got[1], want[1]) {
			t.Fatalf("%s: blocks %v, want %v", name, got, want)
		}
	}
}

// TestFillLeavesNaturallySealedBlocksAlone: only force-emitted blocks are topped
// off. A block the policy seals by itself gets no fillers, and the source is not
// even asked.
func TestFillLeavesNaturallySealedBlocksAlone(t *testing.T) {
	policy := newScriptedPolicy()
	policy.flushEvery = 2
	h := newFillerHarness(t, policy, 8)
	txs := h.addFillers(2)
	s0 := h.process(newTestTx(0), 1, 0)
	s1 := h.process(newTestTx(1), 1, 1)
	h.process(newTestTx(2), 1, 2) // seals [s0 s1] naturally
	if len(h.emitted) != 1 {
		t.Fatalf("expected one natural block, got %d", len(h.emitted))
	}
	block := h.emitted[0]
	if block.Forced || !slices.Equal(blockSeqs(block), []uint64{s0, s1}) || len(fillerSeqs(block)) != 0 {
		t.Fatalf("natural block %v forced=%v fillers=%v", blockSeqs(block), block.Forced, fillerSeqs(block))
	}
	for _, tx := range txs {
		if f, ok := h.source.stored(tx); !ok || f.hasSequence {
			t.Fatalf("a filler was pulled outside a force-emit")
		}
	}
}

// TestFillIsSinglePass: a filler declined by the block is not re-offered to it,
// even though a later filler was placed (which would restart a pending replay).
func TestFillIsSinglePass(t *testing.T) {
	policy := newScriptedPolicy()
	h := newFillerHarness(t, policy, 8)
	h.addFillers(2)
	s0 := h.process(newTestTx(0), 1, 0)
	declined, placed := s0+1, s0+2
	policy.deferOnce[declined] = true // a second offer would be admitted
	out := h.finish()
	if len(out) != 1 || !slices.Equal(blockSeqs(out[0]), []uint64{s0, placed}) {
		t.Fatalf("block %v, want [%d %d]", out, s0, placed)
	}
	if got := h.assembler.observeCount[declined]; got != 1 {
		t.Fatalf("declined filler observed %d times in one fill, want 1", got)
	}
	if h.source.len() != 1 {
		t.Fatalf("source %d, want the declined filler", h.source.len())
	}
	if got := h.builder.fill; got.offers != 2 || got.placed != 1 || got.declined != 1 || got.sealed {
		t.Fatalf("fill stats %+v", got)
	}
}

// TestFillCrossWorkerSealsWhenFull runs the fill against the real multi-lane
// policies. With a 50_000 per-worker limit a lane holds two 21_000-gas executions
// plus their validation slots (the third would end past the limit), so a block
// holds 2*W transactions. The next filler is floor-free and fits nowhere, which
// marks every queue and seals the block during the fill.
func TestFillCrossWorkerSealsWhenFull(t *testing.T) {
	for _, tc := range []struct {
		policy  string
		workers uint64
	}{
		{"cross_worker", 2},
		// ExecLazyOpen with ceil(0.75*4) = 3 warm lanes and one reserve lane.
		{"cw_lazyopen75", 4},
		// Watermark queues: fillers stack above the watermarks, and a
		// non-conflicting no-fit marks every queue and seals.
		{"conflict_aware", 2},
	} {
		t.Run(tc.policy, func(t *testing.T) {
			policy, err := NewPolicyByName(tc.policy, Constraints{Workers: tc.workers, GasLimit: 50_000, LookaheadBatches: 8})
			if err != nil {
				t.Fatal(err)
			}
			h := newFillerHarness(t, policy, 8)
			s0 := h.process(newTestTx(0), 1, 0)
			capacity := int(2 * tc.workers)
			txs := h.addFillers(capacity + 3)

			out := h.finish()
			if len(out) != 1 || !out[0].Forced {
				t.Fatalf("expected one forced block, got %d", len(out))
			}
			block := out[0]
			if len(block.Packed.Txs) != capacity {
				t.Fatalf("block holds %d txs, want the full %d", len(block.Packed.Txs), capacity)
			}
			if got, want := len(fillerSeqs(block)), capacity-1; got != want {
				t.Fatalf("block holds %d fillers, want %d", got, want)
			}
			if !slices.Contains(blockSeqs(block), s0) {
				t.Fatalf("stream tx missing from the block")
			}
			// Fillers reach every lane, including the lazy-open reserve lane: the
			// block cannot seal while a lane is still empty.
			lanes := make(map[int]int)
			for _, pt := range block.Packed.Txs {
				lanes[pt.Execute.WorkerID]++
			}
			for w := 0; w < int(tc.workers); w++ {
				if lanes[w] != 2 {
					t.Fatalf("lane %d holds %d executions, want 2 (lanes %v)", w, lanes[w], lanes)
				}
			}
			if block.Schedule == nil || len(block.Schedule.Txs) != capacity {
				t.Fatalf("schedule must carry a slot pair for every transaction, fillers included")
			}
			// The triggering filler is handed back; the rest were never pulled.
			if got, want := h.source.len(), len(txs)-(capacity-1); got != want {
				t.Fatalf("source %d, want %d", got, want)
			}
			if h.builder.fill.offers != capacity || !h.builder.fill.sealed {
				t.Fatalf("fill stats %+v", h.builder.fill)
			}
		})
	}
}

// TestFillReachesInteriorHoles: conflict floors leave a hole below a lane's
// frontier that the stream can never backfill, and the fill puts a filler there.
// s1 and s2 both read what s0 writes, so both start above s0's validation; s2
// goes to the second lane at that floor, leaving that lane empty below it.
func TestFillReachesInteriorHoles(t *testing.T) {
	policy, err := NewPolicyByName("cw_lazyopen75", Constraints{Workers: 2, GasLimit: 200_000, LookaheadBatches: 8})
	if err != nil {
		t.Fatal(err)
	}
	h := newFillerHarness(t, policy, 8)
	h.assembler.metadataBySeq = map[uint64]TxMetadata{
		0: {WriteSet: AccessSet{"a": {}}},
		1: {ReadSet: AccessSet{"a": {}}, WriteSet: AccessSet{"b": {}}},
		2: {ReadSet: AccessSet{"a": {}}},
	}
	h.process(types.NewTransaction(0, common.HexToAddress("0x1"), nil, 40_000, nil, nil), 1, 0)
	h.process(newTestTx(1), 1, 1)
	s2 := h.process(newTestTx(2), 1, 2)
	h.addFillers(2)
	first := s2 + 1

	out := h.finish()
	if len(out) != 1 || !out[0].Forced {
		t.Fatalf("expected one forced block, got %d", len(out))
	}
	placement := make(map[uint64]PackedTx)
	for _, pt := range out[0].Packed.Txs {
		placement[pt.Candidate.Sequence] = pt
	}
	above, ok := placement[s2]
	if !ok || above.Execute.StartGas == 0 {
		t.Fatalf("test setup: s2 must sit above a hole, got %+v", above.Execute)
	}
	hole, ok := placement[first]
	if !ok || !hole.Candidate.IsFiller() {
		t.Fatalf("first filler was not placed")
	}
	if hole.Execute.WorkerID != above.Execute.WorkerID || hole.Execute.EndGas > above.Execute.StartGas || hole.Validate.EndGas > above.Execute.StartGas {
		t.Fatalf("filler exec %+v val %+v is not in the hole below s2 exec %+v", hole.Execute, hole.Validate, above.Execute)
	}
}

// TestFillVeryBad runs the fill against the real very_bad policy, a
// PendingBeforeEmitFiller. Its first-pass rule declines conflict-free candidates
// once the block is past its warm-up, so the fillers are only placed because
// they go through RetryPushCandidate; its lookahead barrier never force-emits,
// so it fills only at Finish. 63_000 gas holds three 21_000-gas transactions,
// and the third filler seals the block through the retry entry point.
func TestFillVeryBad(t *testing.T) {
	policy, err := NewVeryBadPolicy(Constraints{Workers: 1, GasLimit: 63_000, LookaheadBatches: 1})
	if err != nil {
		t.Fatal(err)
	}
	h := newFillerHarness(t, policy, 1)
	if err := h.builder.SetEmissionMode(EmissionLookahead); err != nil {
		t.Fatal(err)
	}
	h.addFillers(3)
	s0 := h.process(newTestTx(0), 1, 0)
	if out := h.endBatch(1); len(out) != 0 {
		t.Fatalf("very_bad barrier emitted %d blocks", len(out))
	}
	if h.observations() != 1 {
		t.Fatalf("very_bad barrier offered a filler")
	}
	out := h.finish()
	if len(out) != 1 || !out[0].Forced || !slices.Equal(blockSeqs(out[0]), []uint64{s0, s0 + 1, s0 + 2}) {
		t.Fatalf("finish: %v", out)
	}
	if h.source.len() != 1 {
		t.Fatalf("source %d, want the handed-back trigger", h.source.len())
	}
	if got := h.builder.fill; got.offers != 3 || got.placed != 2 || got.declined != 0 || !got.sealed {
		t.Fatalf("fill stats %+v", got)
	}
}

// TestFillSequentialFillSealsOnFirstNoFit: sequential_fill has no decline path,
// so the fill ends at the first filler that does not fit.
func TestFillSequentialFillSealsOnFirstNoFit(t *testing.T) {
	policy, err := NewSequentialFillPolicy(Constraints{Workers: 1, GasLimit: 70_000, LookaheadBatches: 8})
	if err != nil {
		t.Fatal(err)
	}
	h := newFillerHarness(t, policy, 8)
	s0 := h.process(newTestTx(0), 1, 0)
	h.addFillers(4)
	out := h.finish()
	if len(out) != 1 || !out[0].Forced {
		t.Fatalf("expected one forced block, got %d", len(out))
	}
	if got, want := blockSeqs(out[0]), []uint64{s0, s0 + 1, s0 + 2}; !slices.Equal(got, want) {
		t.Fatalf("block %v, want %v", got, want)
	}
	if h.source.len() != 2 {
		t.Fatalf("source %d, want 2", h.source.len())
	}
}

// TestSummaryBuilderFillerMetrics checks the filler accounting: filler gas in
// scheduler gas, stream utilization on the receipt path and on the
// all-scheduler-gas fallback, and the no-filler identity.
func TestSummaryBuilderFillerMetrics(t *testing.T) {
	constraints := Constraints{Workers: 2, GasLimit: 100_000}
	mk := func(nonce, schedulerGas, receiptGas uint64, filler, withReceipt bool) PackedTx {
		c := Candidate{Tx: newTestTx(nonce), Sequence: nonce, BatchID: nonce, Metadata: TxMetadata{GasUsed: schedulerGas}}
		if filler {
			c.BatchID, c.filler = fillerBatchID, true
		}
		if withReceipt {
			c.receipt = &types.Receipt{GasUsed: receiptGas}
		}
		return PackedTx{Candidate: c}
	}
	blockWithGas := func(packed PackedBlock, gasUsed uint64) *types.Block {
		return types.NewBlockWithHeader(&types.Header{Number: big.NewInt(1), GasUsed: gasUsed}).
			WithBody(types.Body{Transactions: packed.Transactions()})
	}
	const capacity = 200_000.0

	t.Run("receipt path", func(t *testing.T) {
		packed := PackedBlock{GasLimit: 100_000, Txs: []PackedTx{
			mk(0, 42_300, 40_000, false, true),
			mk(1, 23_300, 21_000, true, true),
			mk(2, 30_000, 30_000, true, true),
		}}
		path := filepath.Join(t.TempDir(), "ibp.csv")
		w, err := NewIBPCSVWriter(path)
		if err != nil {
			t.Fatal(err)
		}
		sb := NewSummaryBuilder("test", constraints)
		sb.SetIBPWriter(w)
		if err := sb.ObserveEmittedBlock(packed, blockWithGas(packed, 91_000), true); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		s := sb.Summary()
		if s.PackedFillerTxCount != 2 || s.PackedFillerGas != 53_300 {
			t.Fatalf("filler count %d gas %d, want 2 and 53300 (scheduler gas)", s.PackedFillerTxCount, s.PackedFillerGas)
		}
		// Receipt gas of the two fillers: 21000 + 30000, out of the block's 91000.
		if s.PackedFillerGasUsed != 51_000 || s.PackedTotalGasUsed != 91_000 {
			t.Fatalf("filler gas used %d of %d, want 51000 of 91000 (receipt gas)", s.PackedFillerGasUsed, s.PackedTotalGasUsed)
		}
		if s.PackedTotalGas != 95_600 {
			t.Fatalf("total gas %d: fillers must stay in the total", s.PackedTotalGas)
		}
		if got, want := s.AveragePackedUtilization, 91_000/capacity; got != want {
			t.Fatalf("utilization %v want %v", got, want)
		}
		// Block gas used minus the fillers' receipt gas: 91000 - 51000.
		if got, want := s.AverageStreamUtilization, 40_000/capacity; got != want {
			t.Fatalf("stream utilization %v want %v", got, want)
		}
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		rows, err := csv.NewReader(f).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		n := len(rows[0])
		if got, want := rows[0][n-3:], []string{"filler_tx_count", "filler_gas", "stream_utilization"}; !slices.Equal(got, want) {
			t.Fatalf("ibp header tail %v, want %v appended last", got, want)
		}
		if got, want := rows[1][n-3:], []string{"2", "53300", "0.2000"}; !slices.Equal(got, want) {
			t.Fatalf("ibp row tail %v, want %v", got, want)
		}
	})

	t.Run("scheduler gas fallback", func(t *testing.T) {
		// A filler without a receipt: the whole numerator switches to scheduler
		// gas, 95600 - 53300, never block gas minus scheduler gas.
		packed := PackedBlock{GasLimit: 100_000, Txs: []PackedTx{
			mk(0, 42_300, 40_000, false, true),
			mk(1, 23_300, 0, true, false),
			mk(2, 30_000, 30_000, true, true),
		}}
		for name, block := range map[string]*types.Block{
			"no block":             nil,
			"filler lacks receipt": blockWithGas(packed, 91_000),
		} {
			sb := NewSummaryBuilder("test", constraints)
			if err := sb.ObserveEmittedBlock(packed, block, true); err != nil {
				t.Fatal(err)
			}
			if got, want := sb.Summary().AverageStreamUtilization, 42_300/capacity; got != want {
				t.Fatalf("%s: stream utilization %v want %v", name, got, want)
			}
			// Only the filler with a receipt counts toward gas used.
			if got := sb.Summary().PackedFillerGasUsed; got != 30_000 {
				t.Fatalf("%s: filler gas used %d, want 30000", name, got)
			}
		}
		// Every filler has a receipt, but the (synthetic) header's gas used is
		// below their receipt gas: subtracting would wrap, so scheduler gas it is.
		withReceipts := PackedBlock{GasLimit: 100_000, Txs: []PackedTx{
			mk(0, 42_300, 40_000, false, true),
			mk(1, 23_300, 21_000, true, true),
		}}
		sb := NewSummaryBuilder("test", constraints)
		if err := sb.ObserveEmittedBlock(withReceipts, blockWithGas(withReceipts, 0), true); err != nil {
			t.Fatal(err)
		}
		if got, want := sb.Summary().AverageStreamUtilization, 42_300/capacity; got != want {
			t.Fatalf("synthetic zero header: stream utilization %v want %v", got, want)
		}
	})

	t.Run("two blocks", func(t *testing.T) {
		// Averages run over all blocks, and the ibp.csv filler columns sum to the
		// summary's totals.
		first := PackedBlock{GasLimit: 100_000, Txs: []PackedTx{mk(0, 40_000, 40_000, false, true), mk(1, 20_000, 20_000, true, true)}}
		second := PackedBlock{GasLimit: 100_000, Txs: []PackedTx{mk(2, 80_000, 80_000, false, true), mk(3, 30_000, 30_000, true, true), mk(4, 10_000, 10_000, true, true)}}
		path := filepath.Join(t.TempDir(), "ibp.csv")
		w, err := NewIBPCSVWriter(path)
		if err != nil {
			t.Fatal(err)
		}
		sb := NewSummaryBuilder("test", constraints)
		sb.SetIBPWriter(w)
		if err := sb.ObserveEmittedBlock(first, blockWithGas(first, 60_000), true); err != nil {
			t.Fatal(err)
		}
		if err := sb.ObserveEmittedBlock(second, blockWithGas(second, 120_000), true); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		s := sb.Summary()
		// Runtime floats, summed in block order like the builder does; a constant
		// expression would be folded exactly and differ in the last bit.
		streamGas, totalGas := []float64{40_000, 80_000}, []float64{60_000, 120_000}
		if got, want := s.AverageStreamUtilization, (streamGas[0]/capacity+streamGas[1]/capacity)/2; got != want {
			t.Fatalf("average stream utilization %v want %v", got, want)
		}
		if got, want := s.AveragePackedUtilization, (totalGas[0]/capacity+totalGas[1]/capacity)/2; got != want {
			t.Fatalf("average utilization %v want %v", got, want)
		}
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		rows, err := csv.NewReader(f).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		col := func(name string) int { return slices.Index(rows[0], name) }
		var txs, gas uint64
		for _, row := range rows[1:] {
			n, _ := strconv.ParseUint(row[col("filler_tx_count")], 10, 64)
			g, _ := strconv.ParseUint(row[col("filler_gas")], 10, 64)
			txs, gas = txs+n, gas+g
		}
		// Cross-block accumulation of the receipt-gas totals: 20000 + 40000 of
		// 60000 + 120000.
		if s.PackedFillerGasUsed != 60_000 || s.PackedTotalGasUsed != 180_000 {
			t.Fatalf("filler gas used %d of %d, want 60000 of 180000", s.PackedFillerGasUsed, s.PackedTotalGasUsed)
		}
		if len(rows) != 3 || txs != uint64(s.PackedFillerTxCount) || gas != s.PackedFillerGas || txs != 3 || gas != 60_000 {
			t.Fatalf("ibp filler columns sum to %d txs / %d gas over %d rows; summary has %d / %d", txs, gas, len(rows)-1, s.PackedFillerTxCount, s.PackedFillerGas)
		}
	})

	t.Run("no fillers", func(t *testing.T) {
		packed := PackedBlock{GasLimit: 100_000, Txs: []PackedTx{mk(0, 42_300, 40_000, false, true), mk(1, 21_000, 0, false, false)}}
		for _, block := range []*types.Block{nil, blockWithGas(packed, 61_000)} {
			sb := NewSummaryBuilder("test", constraints)
			if err := sb.ObserveEmittedBlock(packed, block, false); err != nil {
				t.Fatal(err)
			}
			s := sb.Summary()
			if s.PackedFillerTxCount != 0 || s.PackedFillerGas != 0 || s.PackedFillerGasUsed != 0 || s.FillerPasses != 0 || s.FillerSource != nil {
				t.Fatalf("filler fields must be zero without fillers: %+v", s)
			}
			if s.AverageStreamUtilization != s.AveragePackedUtilization {
				t.Fatalf("stream utilization %v must equal utilization %v without fillers", s.AverageStreamUtilization, s.AveragePackedUtilization)
			}
		}
	})
}

// TestSummaryIBPGas: the summary reports the gas-weighted IBP next to the
// count-based one: per-block IBPGas = packed scheduler gas / longest gas chain,
// averaged over blocks, and the aggregate = total gas / total gas chain; a
// block without a gas chain counts as 0 and adds nothing to the totals.
func TestSummaryIBPGas(t *testing.T) {
	mk := func(nonce, gas uint64) PackedTx {
		return PackedTx{Candidate: Candidate{Tx: newTestTx(nonce), Sequence: nonce, BatchID: nonce, Metadata: TxMetadata{GasUsed: gas}}}
	}
	sb := NewSummaryBuilder("test", Constraints{Workers: 2, GasLimit: 100_000})
	// Block 1: 3 txs of 10_000 gas, chain of 2 txs / 20_000 gas: IBP 1.5, IBPGas 1.5.
	first := PackedBlock{GasLimit: 100_000, LongestChain: 2, LongestGasChain: 20_000, Txs: []PackedTx{mk(0, 10_000), mk(1, 10_000), mk(2, 10_000)}}
	// Block 2: 2 txs of 30_000 and 10_000, chain of 1 tx / 30_000 gas: IBP 2, IBPGas 4/3.
	second := PackedBlock{GasLimit: 100_000, LongestChain: 1, LongestGasChain: 30_000, Txs: []PackedTx{mk(3, 30_000), mk(4, 10_000)}}
	// Block 3: no gas chain computed: IBP 1, IBPGas 0.
	third := PackedBlock{GasLimit: 100_000, LongestChain: 1, Txs: []PackedTx{mk(5, 10_000)}}
	for _, packed := range []PackedBlock{first, second, third} {
		if err := sb.ObserveEmittedBlock(packed, nil, false); err != nil {
			t.Fatal(err)
		}
	}
	s := sb.Summary()
	if s.TotalLongestGasChain != 50_000 || s.MaxLongestGasChain != 30_000 {
		t.Fatalf("gas chain totals %d max %d, want 50000 and 30000", s.TotalLongestGasChain, s.MaxLongestGasChain)
	}
	// Runtime summation differs from a folded constant in the last bit.
	if want := (1.5 + 40_000/30_000.0 + 0) / 3; math.Abs(s.AverageIBPGas-want) > 1e-12 {
		t.Fatalf("average IBP gas %v, want %v", s.AverageIBPGas, want)
	}
	if want := 80_000 / 50_000.0; s.AggregateIBPGas != want {
		t.Fatalf("aggregate IBP gas %v, want %v", s.AggregateIBPGas, want)
	}
	if want := (1.5 + 2 + 1) / 3; s.AverageIBP != want {
		t.Fatalf("average IBP %v, want %v (unchanged)", s.AverageIBP, want)
	}
}
