package repack

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"math"
	"math/big"
	"slices"
	"strings"
	"testing"

	"github.com/ava-labs/avalanchego/tests"
	"github.com/ava-labs/avalanchego/utils/logging"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/crypto"
	"github.com/ava-labs/libevm/rlp"
)

var replicaTestChainID = big.NewInt(43114)

// replicaRange is an in-memory block range: RLP-encoded blocks, re-decoded on
// every reader call so each pass yields fresh transaction objects, plus the
// transactions in range order for assertions.
type replicaRange struct {
	encoded [][]byte
	txs     []*types.Transaction
	senders []common.Address
	calls   int
}

// newReplicaRange signs txsPerBlock[i] transactions into block i+1 (a zero
// entry makes an empty block), each from its own key.
func newReplicaRange(t *testing.T, signer types.Signer, txsPerBlock ...int) *replicaRange {
	t.Helper()
	r := &replicaRange{}
	nonce := uint64(0)
	for i, n := range txsPerBlock {
		var txs []*types.Transaction
		for j := 0; j < n; j++ {
			key, err := crypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			tx := signReplicaTx(t, signer, key, nonce)
			nonce++
			txs = append(txs, tx)
			r.txs = append(r.txs, tx)
			r.senders = append(r.senders, crypto.PubkeyToAddress(key.PublicKey))
		}
		block := types.NewBlockWithHeader(&types.Header{Number: big.NewInt(int64(i + 1))}).WithBody(types.Body{Transactions: txs})
		raw, err := rlp.EncodeToBytes(block)
		if err != nil {
			t.Fatal(err)
		}
		r.encoded = append(r.encoded, raw)
	}
	return r
}

func signReplicaTx(t *testing.T, signer types.Signer, key *ecdsa.PrivateKey, nonce uint64) *types.Transaction {
	t.Helper()
	tx, err := types.SignNewTx(key, signer, &types.DynamicFeeTx{
		ChainID: replicaTestChainID, Nonce: nonce, To: &common.Address{1},
		Gas: 21_000, GasFeeCap: big.NewInt(1), GasTipCap: big.NewInt(1),
	})
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

// reader returns a BlockRangeReader over the range. failAt, if >= 0, makes
// every pass emit a reader error in place of block failAt.
func (r *replicaRange) reader(failAt int) BlockRangeReader {
	return func() (<-chan DecodedBlockResult, error) {
		r.calls++
		out := make(chan DecodedBlockResult)
		go func() {
			defer close(out)
			for i, raw := range r.encoded {
				if i == failAt {
					out <- DecodedBlockResult{Height: uint64(i + 1), Err: errors.New("injected reader failure")}
					return
				}
				var block types.Block
				if err := rlp.DecodeBytes(raw, &block); err != nil {
					out <- DecodedBlockResult{Err: err}
					return
				}
				out <- DecodedBlockResult{Block: &block, Height: uint64(i + 1)}
			}
		}()
		return out, nil
	}
}

// drain pulls fillers until Next reports nothing, reporting each as placed.
func drain(s *ReplicaFillerSource) []Filler {
	var out []Filler
	for {
		f, ok := s.Next()
		if !ok {
			return out
		}
		s.Placed(f)
		out = append(out, f)
	}
}

func hashes(fillers []Filler) []common.Hash {
	out := make([]common.Hash, len(fillers))
	for i, f := range fillers {
		out[i] = f.Tx.Hash()
	}
	return out
}

func rangeHashes(r *replicaRange) []common.Hash {
	out := make([]common.Hash, len(r.txs))
	for i, tx := range r.txs {
		out[i] = tx.Hash()
	}
	return out
}

// TestReplicaSourceOffersEveryTxOnceAtRatioOne: p = 1 is one full pass in
// block and index order, empty blocks stepped over, with recovered senders,
// then exhausted for good.
func TestReplicaSourceOffersEveryTxOnceAtRatioOne(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 3, 0, 2)
	src, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlRatio, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if src.Exhausted() {
		t.Fatal("exhausted before any pull")
	}
	got := drain(src)
	if !slices.Equal(hashes(got), rangeHashes(rng)) {
		t.Fatalf("offered %v, want the range in order %v", hashes(got), rangeHashes(rng))
	}
	for i, f := range got {
		if f.Sender != rng.senders[i] {
			t.Fatalf("filler %d sender %s, want %s", i, f.Sender, rng.senders[i])
		}
	}
	if !src.Exhausted() || src.Err() != nil {
		t.Fatalf("exhausted %v err %v, want exhausted cleanly", src.Exhausted(), src.Err())
	}
	if _, ok := src.Next(); ok {
		t.Fatal("Next after exhaustion handed out a filler")
	}
	stats := src.Stats()
	if stats.Passes != 1 || rng.calls != 1 || stats.Scanned != 5 || stats.Offered != 5 || stats.Placed != 5 || stats.Declined != 0 || !stats.Exhausted {
		t.Fatalf("stats %+v (reader calls %d)", stats, rng.calls)
	}
	if stats.Control != FillerControlRatio || stats.P != 1 || stats.Seed != 1 {
		t.Fatalf("stats must carry the configured control, p and seed: %+v", stats)
	}
}

// TestReplicaSourceExhaustedFlipsAtEndOfLastPass: Exhausted becomes true on
// the Next that finds the range empty, not when the last filler is handed out.
func TestReplicaSourceExhaustedFlipsAtEndOfLastPass(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 2)
	src, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlRatio, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		f, ok := src.Next()
		if !ok {
			t.Fatalf("pull %d: nothing", i)
		}
		src.Placed(f)
		if src.Exhausted() {
			t.Fatalf("exhausted after handing out filler %d", i)
		}
	}
	if _, ok := src.Next(); ok || !src.Exhausted() {
		t.Fatalf("expected the empty pull to exhaust the source")
	}
}

// TestReplicaSourceFractionalRatioIsDeterministic: a fractional p offers a
// seed-determined subsequence of the range, close to the p fraction.
func TestReplicaSourceFractionalRatioIsDeterministic(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 100, 100, 100, 100)
	offered := func(seed uint64) []common.Hash {
		src, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlRatio, 0.5, seed)
		if err != nil {
			t.Fatal(err)
		}
		return hashes(drain(src))
	}
	first, again, other := offered(7), offered(7), offered(8)
	if !slices.Equal(first, again) {
		t.Fatal("same seed, different subsequence")
	}
	if slices.Equal(first, other) {
		t.Fatal("different seeds gave the same subsequence")
	}
	// A subsequence of the range, in order.
	all := rangeHashes(rng)
	pos := 0
	for _, h := range first {
		for pos < len(all) && all[pos] != h {
			pos++
		}
		if pos == len(all) {
			t.Fatalf("offered %s out of range order", h)
		}
		pos++
	}
	if n := len(first); n < 150 || n > 250 {
		t.Fatalf("offered %d of 400 at p = 0.5", n)
	}
}

// TestReplicaSourceMultiplePasses: p = 2.5 is two full passes and one at 0.5,
// the reader is opened once per pass, and a transaction replicated in two
// passes is two distinct objects.
func TestReplicaSourceMultiplePasses(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 100, 100)
	src, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlRatio, 2.5, 3)
	if err != nil {
		t.Fatal(err)
	}
	got := drain(src)
	all := rangeHashes(rng)
	n := len(all) // 200
	if len(got) < 2*n {
		t.Fatalf("offered %d, want at least the two full passes (%d)", len(got), 2*n)
	}
	if !slices.Equal(hashes(got[:2*n]), append(slices.Clone(all), all...)) {
		t.Fatal("the first two passes must offer the whole range twice, in order")
	}
	if third := len(got) - 2*n; third < 60 || third > 140 {
		t.Fatalf("third pass offered %d of %d at 0.5", third, n)
	}
	if got[0].Tx == got[n].Tx {
		t.Fatal("a transaction replicated in two passes must be a fresh object")
	}
	stats := src.Stats()
	if stats.Passes != 3 || rng.calls != 3 || !stats.Exhausted || stats.Scanned != 600 {
		t.Fatalf("stats %+v (reader calls %d)", stats, rng.calls)
	}
}

// TestReplicaSourceNeverReoffersAndCounts: a declined filler is dropped, the
// counters add up, and the walk counter is reset by Placed and by Declined.
func TestReplicaSourceNeverReoffersAndCounts(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 8)
	src, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlRatio, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	pull := func() Filler {
		t.Helper()
		f, ok := src.Next()
		if !ok {
			t.Fatal("source ran dry early")
		}
		return f
	}
	a, b, c := pull(), pull(), pull() // walk 3
	src.Placed(a)                     // reset by Placed
	d := pull()                       // walk 1
	src.Declined(b)
	src.Declined(c)
	src.Declined(d)                   // reset by Declined
	e, f, g := pull(), pull(), pull() // walk 3; without the Declined reset it would read 4
	src.Placed(g)
	h := pull() // walk 1
	src.Placed(h)
	src.Declined(e)
	src.Declined(f)
	if _, ok := src.Next(); ok {
		t.Fatal("a declined filler was re-offered, or the range grew")
	}
	seen := hashes([]Filler{a, b, c, d, e, f, g, h})
	if !slices.Equal(seen, rangeHashes(rng)) {
		t.Fatalf("offered %v, want each of the range once", seen)
	}
	stats := src.Stats()
	if stats.Offered != 8 || stats.Placed != 3 || stats.Declined != 5 || stats.Placed+stats.Declined != stats.Offered {
		t.Fatalf("stats %+v", stats)
	}
	if stats.MaxWalk != 3 {
		t.Fatalf("max walk %d, want 3 (reset by Placed and by Declined)", stats.MaxWalk)
	}
}

// TestReplicaSourceReaderErrorStops: a reader failure stops the source with
// Err set and Exhausted false; the fillers before it were offered.
func TestReplicaSourceReaderErrorStops(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 2, 2)
	src, err := NewReplicaFillerSource(rng.reader(1), signer, FillerControlRatio, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	got := drain(src)
	if len(got) != 2 {
		t.Fatalf("offered %d before the failure, want the first block's 2", len(got))
	}
	if src.Err() == nil || !strings.Contains(src.Err().Error(), "injected reader failure") || src.Exhausted() {
		t.Fatalf("err %v exhausted %v, want the reader error and not exhausted", src.Err(), src.Exhausted())
	}
	if _, ok := src.Next(); ok {
		t.Fatal("Next after an error handed out a filler")
	}
	if src.Stats().Exhausted {
		t.Fatal("an error stop must not report exhaustion")
	}
}

// TestReplicaSourceReaderOpenErrorStops: a failure to open a pass stops the
// source too.
func TestReplicaSourceReaderOpenErrorStops(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	reader := func() (<-chan DecodedBlockResult, error) { return nil, errors.New("cannot open") }
	src, err := NewReplicaFillerSource(reader, signer, FillerControlRatio, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := src.Next(); ok || src.Err() == nil || !strings.Contains(src.Err().Error(), "cannot open") {
		t.Fatalf("ok %v err %v", ok, src.Err())
	}
}

// TestReplicaSourceSenderRecoveryFailureStops: a transaction signed for
// another chain cannot be recovered with the source's signer; the run fails.
func TestReplicaSourceSenderRecoveryFailureStops(t *testing.T) {
	rng := newReplicaRange(t, types.LatestSignerForChainID(replicaTestChainID), 1)
	src, err := NewReplicaFillerSource(rng.reader(-1), types.LatestSignerForChainID(big.NewInt(1)), FillerControlRatio, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := src.Next(); ok || src.Err() == nil || !strings.Contains(src.Err().Error(), "recover sender") {
		t.Fatalf("ok %v err %v", ok, src.Err())
	}
}

// TestReplicaSourceRejectsInvalidP: negative, NaN, infinite and zero values
// are rejected by the constructor; ValidateFillerP accepts zero (it means "no
// source"), requires an integer under count control, and rejects an unknown
// control.
func TestReplicaSourceRejectsInvalidP(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 1)
	for _, p := range []float64{-1, math.NaN(), math.Inf(1), math.Inf(-1), 0} {
		if _, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlRatio, p, 1); err == nil {
			t.Fatalf("ratio %v accepted", p)
		}
	}
	if err := ValidateFillerP(FillerControlRatio, 0); err != nil {
		t.Fatalf("zero must validate (it means no source): %v", err)
	}
	if err := ValidateFillerP(FillerControlRatio, math.Inf(1)); err == nil {
		t.Fatal("+Inf must not validate")
	}
	if err := ValidateFillerP(FillerControlCount, 2.5); err == nil {
		t.Fatal("a fractional cap must not validate under count control")
	}
	if err := ValidateFillerP(FillerControlCount, 3); err != nil {
		t.Fatalf("an integer cap must validate: %v", err)
	}
	if err := ValidateFillerP(FillerControlCount, 1e30); err == nil {
		t.Fatal("a cap beyond the exact-conversion range must not validate")
	}
	if err := ValidateFillerP("bogus", 1); err == nil {
		t.Fatal("an unknown control must not validate")
	}
	if _, err := ParseFillerControl("ratio"); err != nil {
		t.Fatal(err)
	}
	if _, err := ParseFillerControl("cap"); err == nil {
		t.Fatal("unknown control string accepted")
	}
	if _, err := NewReplicaFillerSource(nil, signer, FillerControlRatio, 1, 1); err == nil {
		t.Fatal("nil reader accepted")
	}
}

// TestFillerExhaustionTracker: the first observation that sees the source
// exhausted fixes the height; none leaves it at 0.
func TestFillerExhaustionTracker(t *testing.T) {
	var tr FillerExhaustionTracker
	tr.Observe(false, 5)
	if tr.Height() != 0 {
		t.Fatalf("height %d before exhaustion, want 0", tr.Height())
	}
	tr.Observe(true, 7)
	tr.Observe(true, 9)
	if tr.Height() != 7 {
		t.Fatalf("height %d, want the first exhausted observation (7)", tr.Height())
	}
	var never FillerExhaustionTracker
	never.Observe(false, 100)
	if never.Height() != 0 {
		t.Fatal("a source that never exhausted must report 0")
	}
}

// TestReplicaSourceFillsBuilder runs the real source against the builder: the
// stream feeds the first transaction of the range, the forced block at Finish
// is topped off with replicas of the rest, the replica of the transaction
// already in the block is skipped by hash and dropped, and with p = 2 the
// second pass starts inside the same fill without tripping the builder's
// double-offer check (the reader yields fresh objects).
func TestReplicaSourceFillsBuilder(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	for _, tc := range []struct {
		name          string
		ratio         float64
		wantPlaced    uint64
		wantDeclined  uint64
		wantPasses    int
		wantBlockSize int
	}{
		// Range A B C; the block holds A; A' skipped, B' and C' placed.
		{"one pass", 1, 2, 1, 1, 3},
		// Two passes inside one fill: A' skipped, B' C' placed, then A'' skipped
		// (a fresh object, so no double-offer error), B'' C'' skipped as
		// duplicates of the B' C' now in the block.
		{"two passes in one fill", 2, 2, 4, 2, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rng := newReplicaRange(t, signer, 3)
			policy := newScriptedPolicy()
			assembler := &fakeAssembler{signer: signer}
			builder := NewTxnBatchBuilder(policy, assembler, 8)
			src, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlRatio, tc.ratio, 1)
			if err != nil {
				t.Fatal(err)
			}
			builder.SetFillerSource(src)
			if _, err := builder.ProcessTx(rng.txs[0], 1, 0); err != nil {
				t.Fatal(err)
			}
			out, err := builder.Finish()
			if err != nil {
				t.Fatal(err)
			}
			if len(out) != 1 || !out[0].Forced || len(out[0].Packed.Txs) != tc.wantBlockSize {
				t.Fatalf("expected one forced block of %d txs, got %v", tc.wantBlockSize, out)
			}
			got := make(map[common.Hash]int)
			for _, pt := range out[0].Packed.Txs {
				got[pt.Candidate.Tx.Hash()]++
			}
			for _, tx := range rng.txs {
				if got[tx.Hash()] != 1 {
					t.Fatalf("block holds %s %d times, want once", tx.Hash(), got[tx.Hash()])
				}
			}
			if out[0].Packed.Txs[0].Candidate.IsFiller() || !out[0].Packed.Txs[1].Candidate.IsFiller() {
				t.Fatal("the stream tx must not be a filler and the replicas must be")
			}
			if src.Err() != nil {
				t.Fatalf("source error: %v", src.Err())
			}
			stats := src.Stats()
			if stats.Placed != tc.wantPlaced || stats.Declined != tc.wantDeclined || stats.Passes != tc.wantPasses || !stats.Exhausted {
				t.Fatalf("stats %+v", stats)
			}
			if rng.calls != tc.wantPasses {
				t.Fatalf("reader opened %d times, want %d", rng.calls, tc.wantPasses)
			}
		})
	}
}

// TestReplicaSourceReadsLevelDBRange runs the source against the real block
// store path: blocks written with the package's LevelDBBlockWriter, read back
// through CreateDecodedBlockChanFromLevelDB (a read-only open per pass), with
// p = 2 so the second pass opens the directory while the first pass's handle
// is still open. Every transaction comes back twice, in order, as fresh
// objects, and the run ends exhausted without error.
func TestReplicaSourceReadsLevelDBRange(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 3, 0, 2) // heights 1, 2 (empty), 3
	dir := t.TempDir()
	writer, err := NewLevelDBBlockWriter(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range rng.encoded {
		var block types.Block
		if err := rlp.DecodeBytes(raw, &block); err != nil {
			t.Fatal(err)
		}
		if err := writer.WriteBlock(&block, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	// The reader registers each read-only open's Close with the context; Recover
	// runs them at the end of the test, and the handlers make a Close failure
	// fail the test instead of vanishing into the null logger.
	tc := tests.NewTestContextWithArgs(context.Background(), logging.NoLog{}, t.Errorf, func(r any) { t.Errorf("panic in test context: %v", r) })
	defer tc.Recover()
	opens := 0
	reader := func() (<-chan DecodedBlockResult, error) {
		opens++
		return CreateDecodedBlockChanFromLevelDB(tc, dir, 1, 3, 1)
	}
	src, err := NewReplicaFillerSource(reader, signer, FillerControlRatio, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	got := drain(src)
	all := rangeHashes(rng)
	if !slices.Equal(hashes(got), append(slices.Clone(all), all...)) {
		t.Fatalf("offered %v, want the range twice in order %v", hashes(got), all)
	}
	for i, f := range got {
		if f.Sender != rng.senders[i%len(all)] {
			t.Fatalf("filler %d sender %s, want %s", i, f.Sender, rng.senders[i%len(all)])
		}
	}
	if got[0].Tx == got[len(all)].Tx {
		t.Fatal("the second pass must decode fresh objects")
	}
	if src.Err() != nil || !src.Exhausted() || opens != 2 {
		t.Fatalf("err %v exhausted %v opens %d, want clean exhaustion after 2 opens", src.Err(), src.Exhausted(), opens)
	}
	stats := src.Stats()
	if stats.Passes != 2 || stats.Scanned != 10 || stats.Offered != 10 || stats.Placed != 10 {
		t.Fatalf("stats %+v", stats)
	}
}

// TestReplicaSourceCountControl: under count control p caps placed fillers.
// The source cycles through the range as often as needed (the cap exceeds the
// range), declines do not consume the cap, exactly p fillers are placed, and
// the source is then exhausted for good.
func TestReplicaSourceCountControl(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 2, 1) // 3 txs
	src, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlCount, 5, 1)
	if err != nil {
		t.Fatal(err)
	}
	placed := 0
	for i := 0; ; i++ {
		f, ok := src.Next()
		if !ok {
			break
		}
		// Decline every other offer; only placements count toward the cap.
		if i%2 == 0 {
			src.Placed(f)
			placed++
		} else {
			src.Declined(f)
		}
	}
	if placed != 5 {
		t.Fatalf("placed %d, want the cap 5", placed)
	}
	if !src.Exhausted() || src.Err() != nil {
		t.Fatalf("exhausted %v err %v, want exhausted at the cap", src.Exhausted(), src.Err())
	}
	if _, ok := src.Next(); ok {
		t.Fatal("Next after the cap handed out a filler")
	}
	stats := src.Stats()
	// 9 offers (5 placed, 4 declined) over a 3-tx range is 3 passes.
	if stats.Control != FillerControlCount || stats.P != 5 || stats.Offered != 9 || stats.Placed != 5 || stats.Declined != 4 || stats.Passes != 3 || rng.calls != 3 || !stats.Exhausted || stats.StarvedFills != 0 {
		t.Fatalf("stats %+v (reader calls %d)", stats, rng.calls)
	}
}

// TestReplicaSourceCountControlEndsStarvedFill: under count control a fill in
// which a whole pass places nothing is ended (Next false) without exhausting
// the source; the next fill gets a fresh pass, and the cap still holds.
func TestReplicaSourceCountControlEndsStarvedFill(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 3)
	src, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlCount, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	// Fill 1: decline everything. The pass ends inside the fill with nothing
	// placed, so Next returns false; the builder would then force-emit.
	var leftover []Filler
	for {
		f, ok := src.Next()
		if !ok {
			break
		}
		leftover = append(leftover, f)
	}
	if len(leftover) != 3 || src.Exhausted() {
		t.Fatalf("starved fill handed out %d (want the whole pass, 3) exhausted %v", len(leftover), src.Exhausted())
	}
	for _, f := range leftover {
		src.Declined(f)
	}
	if got := src.Stats(); got.StarvedFills != 1 || got.Passes != 1 {
		t.Fatalf("stats after the starved fill %+v", got)
	}
	// Fill 2: a fresh pass; place the first two and hit the cap.
	for i := 0; i < 2; i++ {
		f, ok := src.Next()
		if !ok {
			t.Fatalf("fill 2 pull %d: nothing", i)
		}
		src.Placed(f)
	}
	if _, ok := src.Next(); ok || !src.Exhausted() {
		t.Fatal("expected the cap to exhaust the source")
	}
	if got := src.Stats(); got.Passes != 2 || got.Placed != 2 || got.Declined != 3 || got.StarvedFills != 1 {
		t.Fatalf("final stats %+v", got)
	}
}

// TestReplicaSourceCountControlFillsBuilder: count control against the
// builder. The stream feeds A; the cap is 1; the fill skips A' by hash, places
// B', and the source is exhausted with B' the only filler.
func TestReplicaSourceCountControlFillsBuilder(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 3)
	policy := newScriptedPolicy()
	assembler := &fakeAssembler{signer: signer}
	builder := NewTxnBatchBuilder(policy, assembler, 8)
	src, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlCount, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	builder.SetFillerSource(src)
	if _, err := builder.ProcessTx(rng.txs[0], 1, 0); err != nil {
		t.Fatal(err)
	}
	out, err := builder.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || len(out[0].Packed.Txs) != 2 || out[0].Packed.Txs[1].Candidate.Tx.Hash() != rng.txs[1].Hash() {
		t.Fatalf("expected [A B'], got %v", out)
	}
	if src.Err() != nil || !src.Exhausted() {
		t.Fatalf("err %v exhausted %v", src.Err(), src.Exhausted())
	}
	if got := src.Stats(); got.Placed != 1 || got.Declined != 1 || got.Offered != 2 || got.Passes != 1 || got.StarvedFills != 0 {
		t.Fatalf("stats %+v", got)
	}
}

// TestReplicaSourceCountControlStarvedFillStartingMidPass: the starvation
// bound fires only when a whole pass has been handed out inside one fill. A
// fill that starts mid-pass and places nothing is not ended at that pass's
// end (fewer than a pass's hand-outs since the fill began) but at the end of
// the next pass, so a barren fill walks at most about two passes.
func TestReplicaSourceCountControlStarvedFillStartingMidPass(t *testing.T) {
	signer := types.LatestSignerForChainID(replicaTestChainID)
	rng := newReplicaRange(t, signer, 3)
	src, err := NewReplicaFillerSource(rng.reader(-1), signer, FillerControlCount, 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	// Fill 1: one hand-out, placed; the fill ends with no leftovers, so no
	// Declined burst. The pass is at offset 1 of 3.
	f, ok := src.Next()
	if !ok {
		t.Fatal("fill 1: nothing")
	}
	src.Placed(f)
	// Fill 2: decline everything. The current pass ends after 2 more hand-outs
	// (walk 2 < passOffered 3: no fire), the next pass is handed out whole
	// (walk 5 >= passOffered 3 at its end: fire).
	handed := 0
	var leftover []Filler
	for {
		f, ok := src.Next()
		if !ok {
			break
		}
		handed++
		leftover = append(leftover, f)
	}
	if handed != 5 {
		t.Fatalf("barren fill handed out %d, want 2 (rest of pass 1) + 3 (all of pass 2)", handed)
	}
	for _, f := range leftover {
		src.Declined(f)
	}
	if got := src.Stats(); got.Passes != 2 || got.StarvedFills != 1 || got.Placed != 1 || got.Declined != 5 || src.Exhausted() {
		t.Fatalf("stats %+v exhausted %v", got, src.Exhausted())
	}
}

// TestSummaryFillerPasses: the summary repeats the source's pass count at the
// top level next to the filler counts.
func TestSummaryFillerPasses(t *testing.T) {
	sb := NewSummaryBuilder("test", Constraints{Workers: 1, GasLimit: 1})
	sb.SetFillerSourceStats(FillerSourceStats{Control: FillerControlCount, P: 5, Passes: 3, Placed: 5})
	s := sb.Summary()
	if s.FillerPasses != 3 || s.FillerSource == nil || s.FillerSource.Passes != 3 {
		t.Fatalf("summary %+v", s)
	}
}
