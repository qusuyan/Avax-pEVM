package parallel

import (
	"errors"
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/ava-labs/libevm/triedb"
	"github.com/holiman/uint256"
)

func newDetBlockSTMStateForTest(t *testing.T, txCount int, workers int) *StateDBDeterministicBlockSTMBlockState {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	statedb, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("new state db: %v", err)
	}
	return NewStateDBDeterministicBlockSTMBlockState(statedb, testDetTxHashes(txCount), workers)
}

func newSeededDetBlockSTMStateForTest(t *testing.T, seed func(*state.StateDB), txCount int, workers int) *StateDBDeterministicBlockSTMBlockState {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("new seed state db: %v", err)
	}
	seed(seedState)
	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("commit seed state: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("commit seed trie db: %v", err)
	}
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("recreate state db: %v", err)
	}
	return NewStateDBDeterministicBlockSTMBlockState(statedb, testDetTxHashes(txCount), workers)
}

func testDetTxHashes(txCount int) []common.Hash {
	hashes := make([]common.Hash, txCount)
	for i := range hashes {
		hashes[i] = common.BytesToHash([]byte{byte(i + 1)})
	}
	return hashes
}

func detPublishStorage(s *StateDBDeterministicBlockSTMBlockState, txIndex int, incarnation uint32, gas uint64, addr common.Address, slot common.Hash, value common.Hash) {
	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(value)))
	s.Record(txIndex, incarnation, gas, NewTxReadSet(), ws)
}

func detPublishBalanceSet(s *StateDBDeterministicBlockSTMBlockState, txIndex int, incarnation uint32, gas uint64, addr common.Address, v uint64) {
	ws := NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(v))))
	s.Record(txIndex, incarnation, gas, NewTxReadSet(), ws)
}

func detPublishBalanceDelta(s *StateDBDeterministicBlockSTMBlockState, txIndex int, incarnation uint32, gas uint64, addr common.Address, negative bool, v uint64) {
	ws := NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(negative, uint256.NewInt(v))))
	s.Record(txIndex, incarnation, gas, NewTxReadSet(), ws)
}

func detPublishEmpty(s *StateDBDeterministicBlockSTMBlockState, txIndex int, incarnation uint32, gas uint64) {
	s.Record(txIndex, incarnation, gas, NewTxReadSet(), NewTxWriteSet())
}

func detReadStorage(t *testing.T, s *StateDBDeterministicBlockSTMBlockState, addr common.Address, slot common.Hash, cutoffGas uint64, readerTx int) *VersionedValue {
	t.Helper()
	got, err := s.Read(addr, StorageKey(slot), 0, DetBlockSTMSnapshotVersion(cutoffGas, readerTx))
	if err != nil {
		t.Fatalf("read storage at (gas=%d, tx=%d): %v", cutoffGas, readerTx, err)
	}
	return got
}

func detReadBalance(t *testing.T, s *StateDBDeterministicBlockSTMBlockState, addr common.Address, cutoffGas uint64, readerTx int) *VersionedValue {
	t.Helper()
	got, err := s.Read(addr, BalanceKey(), 0, DetBlockSTMSnapshotVersion(cutoffGas, readerTx))
	if err != nil {
		t.Fatalf("read balance at (gas=%d, tx=%d): %v", cutoffGas, readerTx, err)
	}
	return got
}

func requireEstimateDep(t *testing.T, err error, wantBlocker int) {
	t.Helper()
	var dep *ErrEstimateDependency
	if !errors.As(err, &dep) {
		t.Fatalf("expected estimate dependency, got %v", err)
	}
	if dep.BlockingTx != wantBlocker {
		t.Fatalf("expected blocking tx %d, got %d", wantBlocker, dep.BlockingTx)
	}
}

func TestDetBlockSTMSnapshotPacking(t *testing.T) {
	v := DetBlockSTMSnapshotVersion(123_456, 7)
	if got := detBlockSTMSnapshotGas(v); got != 123_456 {
		t.Fatalf("gas decode: got %d", got)
	}
	if got := detBlockSTMSnapshotTxIndex(v); got != 7 {
		t.Fatalf("tx decode: got %d", got)
	}
	// tx 0 at gas 0 must not collide with COMMITTED_VERSION.
	if DetBlockSTMSnapshotVersion(0, 0) == COMMITTED_VERSION {
		t.Fatalf("snapshot for tx 0 at gas 0 collides with COMMITTED_VERSION")
	}
}

// The two-dimensional visibility matrix: an entry is visible iff its gas is
// strictly below the cutoff AND its txIndex is strictly below the reader.
// In particular a low-gas entry from a HIGHER tx must stay invisible to a
// high-gas reader from a LOWER tx (the packed-order trap).
func TestDetBlockSTMVisibilityMatrix(t *testing.T) {
	addr := common.HexToAddress("0x1111111111111111111111111111111111111111")
	slot := common.HexToHash("0x1")
	s := newDetBlockSTMStateForTest(t, 10, 1)

	// tx 7 publishes at LOW gas 50; tx 2 publishes at HIGH gas 500.
	detPublishStorage(s, 7, 0, 50, addr, slot, common.HexToHash("0x77"))
	detPublishStorage(s, 2, 0, 500, addr, slot, common.HexToHash("0x22"))

	// Reader tx 3 at gas 600: tx 7 filtered by txIndex despite lower gas;
	// tx 2 visible.
	got := detReadStorage(t, s, addr, slot, 600, 3)
	if v, _ := got.Value.Storage(); v != common.HexToHash("0x22") {
		t.Fatalf("reader (600,3) got %v, want tx2's value", v)
	}
	if got.Version != BlockSTMVersion(2, 0) {
		t.Fatalf("reader (600,3) version %d", got.Version)
	}
	// Reader tx 3 at gas 400: tx 2's entry filtered by gas; tx 7 filtered by
	// txIndex -> baseline (empty).
	got = detReadStorage(t, s, addr, slot, 400, 3)
	if got.Version != COMMITTED_VERSION {
		t.Fatalf("reader (400,3) should fall to baseline, got version %d", got.Version)
	}
	// Reader tx 9 at gas 100: tx 7 visible (gas 50 < 100, tx 7 < 9).
	got = detReadStorage(t, s, addr, slot, 100, 9)
	if v, _ := got.Value.Storage(); v != common.HexToHash("0x77") {
		t.Fatalf("reader (100,9) got %v, want tx7's value", v)
	}
	// Reader tx 9 at gas 50: strict gas cutoff excludes the entry AT 50.
	got = detReadStorage(t, s, addr, slot, 50, 9)
	if got.Version != COMMITTED_VERSION {
		t.Fatalf("gas cutoff must be strict; got version %d", got.Version)
	}
}

// A-then-B: with A published at g1 and B (a later incarnation of the same tx)
// at g2 > g1, a cutoff in (g1, g2] must resolve A. All incarnations are kept.
func TestDetBlockSTMMidGasIncarnationRead(t *testing.T) {
	addr := common.HexToAddress("0x2222222222222222222222222222222222222222")
	slot := common.HexToHash("0x1")
	s := newDetBlockSTMStateForTest(t, 4, 1)

	detPublishStorage(s, 0, 0, 100, addr, slot, common.HexToHash("0xaa")) // A
	s.AppendEstimates(0, 0, 150)
	detPublishStorage(s, 0, 1, 200, addr, slot, common.HexToHash("0xbb")) // B

	// Cutoff between A's publish and the estimate: sees A.
	got := detReadStorage(t, s, addr, slot, 150, 2)
	if v, _ := got.Value.Storage(); v != common.HexToHash("0xaa") {
		t.Fatalf("cutoff 150 got %v, want A", v)
	}
	if got.Version != BlockSTMVersion(0, 0) {
		t.Fatalf("cutoff 150 version %d", got.Version)
	}
	// Cutoff between the estimate and B: blocked.
	_, err := s.Read(addr, StorageKey(slot), 0, DetBlockSTMSnapshotVersion(180, 2))
	requireEstimateDep(t, err, 0)
	// Cutoff above B: sees B at incarnation 1.
	got = detReadStorage(t, s, addr, slot, 250, 2)
	if v, _ := got.Value.Storage(); v != common.HexToHash("0xbb") {
		t.Fatalf("cutoff 250 got %v, want B", v)
	}
	if got.Version != BlockSTMVersion(0, 1) {
		t.Fatalf("cutoff 250 version %d", got.Version)
	}
}

// Retract fall-through: after an incarnation drops a key, readers above the
// retract skip the column and see the earlier transaction (or baseline);
// readers below the retract still replay history.
func TestDetBlockSTMRetractFallThrough(t *testing.T) {
	addr := common.HexToAddress("0x3333333333333333333333333333333333333333")
	slotA := common.HexToHash("0xa")
	slotB := common.HexToHash("0xb")
	s := newDetBlockSTMStateForTest(t, 5, 1)

	// tx 0 writes slotB (the earlier fallback target).
	detPublishStorage(s, 0, 0, 50, addr, slotB, common.HexToHash("0x0b"))

	// tx 1 incarnation 0 writes both slots; aborted; incarnation 1 writes
	// only slotA -> slotB retracted at inc 1's publish gas. tx 1 writes to
	// the account tx 0 created without re-creating it: a re-creation would
	// void tx 0's slotB.
	ws := NewTxWriteSet()
	ws.Set(addr, StorageKey(slotA), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x1a"))))
	ws.Set(addr, StorageKey(slotB), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x1b"))))
	s.Record(1, 0, 100, NewTxReadSet(), ws)
	s.AppendEstimates(1, 0, 150)
	ws = NewTxWriteSet()
	ws.Set(addr, StorageKey(slotA), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x2a"))))
	dnwk := s.Record(1, 1, 200, NewTxReadSet(), ws)
	if !dnwk {
		t.Fatalf("incarnation 1 wrote a subset; didNotWriteNewKeys should be true")
	}

	// Reader above the retract: tx 1's slotB column is retracted -> falls to
	// tx 0's value. This is the livelock regression: without retraction the
	// column would end in an estimate and block forever.
	got := detReadStorage(t, s, addr, slotB, 300, 3)
	if v, _ := got.Value.Storage(); v != common.HexToHash("0x0b") {
		t.Fatalf("reader above retract got %v, want tx0's value", v)
	}
	if got.Version != BlockSTMVersion(0, 0) {
		t.Fatalf("reader above retract version %d", got.Version)
	}
	// Reader between publish and estimate: still sees incarnation 0's write.
	got = detReadStorage(t, s, addr, slotB, 150, 3)
	if v, _ := got.Value.Storage(); v != common.HexToHash("0x1b") {
		t.Fatalf("reader below estimate got %v", v)
	}
	// Reader between estimate and retract: blocked on tx 1.
	_, err := s.Read(addr, StorageKey(slotB), 0, DetBlockSTMSnapshotVersion(180, 3))
	requireEstimateDep(t, err, 1)
}

// The all-retracted balance regression: when every visible contribution is a
// retract, the fold must fall through to the BASELINE balance, not Set(0).
func TestDetBlockSTMAllRetractedBalanceFallsToBaseline(t *testing.T) {
	addr := common.HexToAddress("0x4444444444444444444444444444444444444444")
	s := newSeededDetBlockSTMStateForTest(t, func(seed *state.StateDB) {
		seed.CreateAccount(addr)
		seed.SetBalance(addr, uint256.NewInt(100))
	}, 6, 1)

	// tx 2 inc 0 writes a balance delta; aborted; inc 1 writes nothing.
	detPublishBalanceDelta(s, 2, 0, 100, addr, false, 5)
	s.AppendEstimates(2, 0, 150)
	detPublishEmpty(s, 2, 1, 200)

	got := detReadBalance(t, s, addr, 300, 5)
	if got.Version != COMMITTED_VERSION {
		t.Fatalf("all-retracted balance version %d, want COMMITTED_VERSION", got.Version)
	}
	if v, ok := got.Value.Balance(); !ok || v.Uint64() != 100 {
		t.Fatalf("all-retracted balance = %v, want baseline 100", v)
	}

	// Validation of a successor that recorded the baseline read passes; a
	// recorded Set(0) at COMMITTED_VERSION fails on the value comparison.
	goodRead := &VersionedValue{Value: NewBalanceSetValue(uint256.NewInt(100)), Version: COMMITTED_VERSION}
	badRead := &VersionedValue{Value: NewBalanceSetValue(uint256.NewInt(0)), Version: COMMITTED_VERSION}
	account := s.loadAccount(addr)
	if !s.validateBalanceRead(addr, account, 300, 5, 0, goodRead) {
		t.Fatalf("baseline balance read must validate")
	}
	if s.validateBalanceRead(addr, account, 300, 5, 0, badRead) {
		t.Fatalf("Set(0) read must fail validation against baseline 100")
	}
}

// Balance fold semantics in decreasing txIndex order.
func TestDetBlockSTMBalanceFold(t *testing.T) {
	addr := common.HexToAddress("0x5555555555555555555555555555555555555555")
	s := newSeededDetBlockSTMStateForTest(t, func(seed *state.StateDB) {
		seed.CreateAccount(addr)
		seed.SetBalance(addr, uint256.NewInt(1000))
	}, 10, 1)

	// tx 1 publishes Set(200) LATE (high gas); tx 3 and tx 5 publish deltas
	// EARLY (low gas). The fold must run in txIndex order regardless of the
	// gas stamps: Set(200) +10 -3 = 207.
	detPublishBalanceDelta(s, 5, 0, 60, addr, true, 3)
	detPublishBalanceDelta(s, 3, 0, 40, addr, false, 10)
	detPublishBalanceSet(s, 1, 0, 500, addr, 200)

	got := detReadBalance(t, s, addr, 1000, 8)
	if v, _ := got.Value.Balance(); v.Uint64() != 207 {
		t.Fatalf("fold got %v, want 207", v)
	}
	// Latest contributing version is the highest-tx concrete contribution.
	if got.Version != BlockSTMVersion(5, 0) {
		t.Fatalf("latest contributing version %d, want tx5", got.Version)
	}

	// Cutoff below the Set's stamp: only the deltas contribute; resolve
	// against baseline: 1000 +10 -3 = 1007.
	got = detReadBalance(t, s, addr, 100, 8)
	if v, _ := got.Value.Balance(); v.Uint64() != 1007 {
		t.Fatalf("delta-only fold got %v, want 1007", v)
	}
	if got.Version != BlockSTMVersion(5, 0) {
		t.Fatalf("delta-only latest version %d", got.Version)
	}

	// Reader below every contributing tx: baseline only.
	got = detReadBalance(t, s, addr, 1000, 1)
	if v, _ := got.Value.Balance(); v.Uint64() != 1000 {
		t.Fatalf("no-contribution fold got %v, want baseline", v)
	}
	if got.Version != COMMITTED_VERSION {
		t.Fatalf("no-contribution version %d", got.Version)
	}
}

// Exact cancel keeps folding: +7 then -7 nets to zero and must resolve
// against whatever terminates the walk (baseline here), never Set(0).
func TestDetBlockSTMBalanceExactCancel(t *testing.T) {
	addr := common.HexToAddress("0x6666666666666666666666666666666666666666")
	s := newSeededDetBlockSTMStateForTest(t, func(seed *state.StateDB) {
		seed.CreateAccount(addr)
		seed.SetBalance(addr, uint256.NewInt(55))
	}, 6, 1)

	detPublishBalanceDelta(s, 1, 0, 100, addr, false, 7)
	detPublishBalanceDelta(s, 2, 0, 200, addr, true, 7)

	got := detReadBalance(t, s, addr, 500, 4)
	if v, _ := got.Value.Balance(); v.Uint64() != 55 {
		t.Fatalf("exact cancel got %v, want baseline 55", v)
	}
	if got.Version != BlockSTMVersion(2, 0) {
		t.Fatalf("exact cancel latest version %d", got.Version)
	}
}

// An estimate is cleared by a Set from a HIGHER transaction (the walk stops
// at the Set before reaching the estimate) but blocks when no such Set
// exists.
func TestDetBlockSTMBalanceEstimateClearedByHigherSet(t *testing.T) {
	addr := common.HexToAddress("0x7777777777777777777777777777777777777777")
	s := newDetBlockSTMStateForTest(t, 8, 1)

	// tx 1 publishes a delta then aborts -> estimate.
	detPublishBalanceDelta(s, 1, 0, 100, addr, false, 5)
	s.AppendEstimates(1, 0, 150)
	// tx 3 publishes Set(40).
	detPublishBalanceSet(s, 3, 0, 200, addr, 40)

	// Reader tx 6 above everything: the Set at tx 3 terminates the walk
	// before tx 1's estimate is reached.
	got := detReadBalance(t, s, addr, 500, 6)
	if v, _ := got.Value.Balance(); v.Uint64() != 40 {
		t.Fatalf("cleared-estimate fold got %v, want 40", v)
	}
	// Reader tx 2 (between tx 1 and tx 3): only tx 1 is below it -> blocked.
	_, err := s.Read(addr, BalanceKey(), 0, DetBlockSTMSnapshotVersion(500, 2))
	requireEstimateDep(t, err, 1)
	// A delta from a higher tx does NOT clear the estimate.
	detPublishBalanceDelta(s, 5, 0, 300, addr, false, 1)
	_, err = s.Read(addr, BalanceKey(), 0, DetBlockSTMSnapshotVersion(500, 3))
	requireEstimateDep(t, err, 1)
}

// Delta-below-latest regression (the deterministic counterpart of
// TestBlockSTMDeltaValidationDetectsInsertedPredecessor): a
// predecessor publishing a NEW delta below the recorded latest contributor
// does not change the latest contributing version but changes the value —
// the value comparison must catch it.
func TestDetBlockSTMValidationCatchesDeltaBelowLatest(t *testing.T) {
	addr := common.HexToAddress("0x8888888888888888888888888888888888888888")
	s := newSeededDetBlockSTMStateForTest(t, func(seed *state.StateDB) {
		seed.CreateAccount(addr)
		seed.SetBalance(addr, uint256.NewInt(100))
	}, 10, 1)

	// tx 5 publishes +10. Reader tx 7 records (110, latest=tx5).
	detPublishBalanceDelta(s, 5, 0, 100, addr, false, 10)
	recorded := detReadBalance(t, s, addr, 200, 7)
	if v, _ := recorded.Value.Balance(); v.Uint64() != 110 {
		t.Fatalf("recorded read %v, want 110", v)
	}

	rs := NewTxReadSet()
	*rs.GetObjectVersionCache(addr, BalanceKey()) = recorded
	if !s.validateReadSet(rs, 300, 7, 0) {
		t.Fatalf("unchanged chain must validate")
	}

	// tx 2 now publishes +7 below the recorded latest contributor. Version
	// unchanged, value 117 -> validation must fail.
	detPublishBalanceDelta(s, 2, 0, 250, addr, false, 7)
	if s.validateReadSet(rs, 300, 7, 0) {
		t.Fatalf("delta below latest must fail the value comparison")
	}
}

// Cross-tx destruct-gated reads must validate: a predecessor writes a field,
// a later predecessor destructs the account without writing that field, and
// a successor's read (served empty at the lifecycle version) re-resolves to
// the same lifecycle version, because validation resolves through the same
// lifecycle rule as Read instead of the field history alone.
func TestDetBlockSTMValidationOfDestructGatedRead(t *testing.T) {
	addr := common.HexToAddress("0x9999999999999999999999999999999999999999")
	slot := common.HexToHash("0x1")
	s := newDetBlockSTMStateForTest(t, 6, 1)

	// tx 1 creates the account and writes a slot + nonce.
	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xaa"))))
	ws.Set(addr, NonceKey(), testStateObjectValuePtr(NewNonceValue(1)))
	s.Record(1, 0, 100, NewTxReadSet(), ws)

	// tx 2 destructs it WITHOUT writing the slot.
	ws = NewTxWriteSet()
	ws.DestructAccount(addr)
	s.Record(2, 0, 200, NewTxReadSet(), ws)

	// Successor tx 4 reads the slot: destruct-gated empty at tx 2's version.
	got := detReadStorage(t, s, addr, slot, 300, 4)
	if got.Version != BlockSTMVersion(2, 0) {
		t.Fatalf("destruct-gated read version %d, want lifecycle version", got.Version)
	}
	if !got.Value.IsEmpty() {
		t.Fatalf("destruct-gated read must be empty")
	}

	// Validation re-resolves through the full read rule and passes.
	rs := NewTxReadSet()
	*rs.GetObjectVersionCache(addr, StorageKey(slot)) = got
	if !s.validateReadSet(rs, 400, 4, 0) {
		t.Fatalf("destruct-gated read must validate while the destruct stands")
	}
}

// A contract created and self-destructed in one transaction (EIP-6780), then
// re-created at the same address by a later transaction, must not leak the
// first incarnation's storage: the re-creation voids every older field entry,
// so a successor reads the slot as empty at the re-creation's version, as in
// the BlockSTM store's resolveFieldRead. Validation resolves the same way: a
// read served before the re-creation was visible (empty at the destruct's
// version) fails once it is, although the destructing transaction's own
// storage entry carries that same version.
func TestDetBlockSTMRecreateVoidsOlderFieldEntries(t *testing.T) {
	addr := common.HexToAddress("0xaaaa000000000000000000000000000000000009")
	slot := common.HexToHash("0x1")
	s := newDetBlockSTMStateForTest(t, 5, 1)

	// tx 0 creates the contract, writes the slot, and self-destructs it.
	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, NonceKey(), testStateObjectValuePtr(NewNonceValue(1)))
	ws.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xaa"))))
	if !ws.DestructAccount6780(addr) {
		t.Fatalf("an account created in the same transaction must self-destruct")
	}
	s.Record(0, 0, 100, NewTxReadSet(), ws)

	// tx 4 reads the slot while only the destruct is visible, and publishes.
	before := detReadStorage(t, s, addr, slot, 150, 4)
	if !before.Value.IsEmpty() || before.Version != BlockSTMVersion(0, 0) {
		t.Fatalf("read after the destruct = %+v, want empty at tx 0's version", before)
	}
	rs := NewTxReadSet()
	*rs.GetObjectVersionCache(addr, StorageKey(slot)) = before
	s.Record(4, 0, 160, rs, NewTxWriteSet())

	// tx 1 re-creates the contract without writing the slot.
	ws = NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, NonceKey(), testStateObjectValuePtr(NewNonceValue(1)))
	s.Record(1, 0, 200, NewTxReadSet(), ws)

	got := detReadStorage(t, s, addr, slot, 300, 4)
	if v, _ := got.Value.Storage(); !got.Value.IsEmpty() {
		t.Fatalf("the re-created contract leaked the destructed incarnation's slot value %v", v)
	}
	if got.Version != BlockSTMVersion(1, 0) {
		t.Fatalf("read after the re-creation version %d, want tx 1's version", got.Version)
	}
	if s.ValidateReadSetAt(4, 300, 0) {
		t.Fatalf("a read served before the re-creation must fail validation once the re-creation is visible")
	}
	if !s.ValidateReadSetAt(4, 200, 0) {
		t.Fatalf("below the re-creation's stamp the read must still validate")
	}
	reread := NewTxReadSet()
	*reread.GetObjectVersionCache(addr, StorageKey(slot)) = got
	if !s.validateReadSet(reread, 300, 4, 0) {
		t.Fatalf("the read after the re-creation must validate")
	}

	// An estimate on the voided entry cannot change the read, so it does
	// not block it.
	s.AppendEstimates(0, 0, 250)
	got = detReadStorage(t, s, addr, slot, 300, 4)
	if !got.Value.IsEmpty() || got.Version != BlockSTMVersion(1, 0) {
		t.Fatalf("read with tx 0 aborted = %+v, want empty at tx 1's version", got)
	}

	// A write after the re-creation is visible as usual.
	ws = NewTxWriteSet()
	ws.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xcc"))))
	s.Record(2, 0, 350, NewTxReadSet(), ws)
	got = detReadStorage(t, s, addr, slot, 400, 4)
	if v, _ := got.Value.Storage(); v != common.HexToHash("0xcc") || got.Version != BlockSTMVersion(2, 0) {
		t.Fatalf("read after tx 2's write = %+v, want tx 2's value", got)
	}
}

// Stamped read-set selection: validation must pick the publication with the
// highest stamp strictly below its cutoff, not simply the newest.
func TestDetBlockSTMStampedReadSetSelection(t *testing.T) {
	addr := common.HexToAddress("0xaaaa000000000000000000000000000000000001")
	s := newDetBlockSTMStateForTest(t, 4, 1)

	rs0 := NewTxReadSet()
	*rs0.GetObjectVersionCache(addr, NonceKey()) = &VersionedValue{Value: NewNonceValue(0), Version: COMMITTED_VERSION}
	ws := NewTxWriteSet()
	ws.Set(addr, NonceKey(), testStateObjectValuePtr(NewNonceValue(1)))
	s.Record(1, 0, 100, rs0, ws)

	rs1 := NewTxReadSet()
	*rs1.GetObjectVersionCache(addr, NonceKey()) = &VersionedValue{Value: NewNonceValue(9), Version: BlockSTMVersion(0, 0)}
	ws = NewTxWriteSet()
	ws.Set(addr, NonceKey(), testStateObjectValuePtr(NewNonceValue(2)))
	s.Record(1, 1, 300, rs1, ws)

	if got := s.selectRecordedReadSet(1, 200); got != rs0 {
		t.Fatalf("cutoff 200 must select incarnation 0's read set")
	}
	if got := s.selectRecordedReadSet(1, 400); got != rs1 {
		t.Fatalf("cutoff 400 must select incarnation 1's read set")
	}
	if got := s.selectRecordedReadSet(1, 100); got != nil {
		t.Fatalf("cutoff at the first stamp must select nothing")
	}
}

// ValidateReadSetAt fails when a new predecessor publication changes the
// resolved version, and recovers once re-reads record the new version.
func TestDetBlockSTMValidateReadSetAt(t *testing.T) {
	addr := common.HexToAddress("0xaaaa000000000000000000000000000000000002")
	slot := common.HexToHash("0x1")
	s := newDetBlockSTMStateForTest(t, 6, 1)

	// tx 3 reads the slot (baseline) and publishes.
	rs := NewTxReadSet()
	got, err := s.Read(addr, StorageKey(slot), 0, DetBlockSTMSnapshotVersion(100, 3))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	*rs.GetObjectVersionCache(addr, StorageKey(slot)) = got
	s.Record(3, 0, 150, rs, NewTxWriteSet())

	if !s.ValidateReadSetAt(3, 200, 0) {
		t.Fatalf("unchanged read must validate")
	}
	// tx 1 publishes the slot below the validation cutoff -> version changes.
	detPublishStorage(s, 1, 0, 180, addr, slot, common.HexToHash("0x11"))
	if s.ValidateReadSetAt(3, 200, 0) {
		t.Fatalf("new predecessor write must fail validation")
	}
	// But a cutoff below tx 1's stamp still validates (the write is not
	// visible there).
	if !s.ValidateReadSetAt(3, 180, 0) {
		t.Fatalf("cutoff below the new write must still validate")
	}
}

// Estimate marks must supersede within a column while preserving history,
// and dangling estimates must fail finalization.
func TestDetBlockSTMDanglingEstimateRejectedAtWriteBack(t *testing.T) {
	addr := common.HexToAddress("0xaaaa000000000000000000000000000000000003")
	slot := common.HexToHash("0x1")
	s := newDetBlockSTMStateForTest(t, 4, 1)

	detPublishStorage(s, 0, 0, 100, addr, slot, common.HexToHash("0xaa"))
	s.AppendEstimates(0, 0, 150)
	if !s.HasDanglingEstimates() {
		t.Fatalf("estimate must be dangling before re-publication")
	}
	if err := s.WriteBack(false); err == nil {
		t.Fatalf("WriteBack must reject dangling estimates")
	}
	// Re-publication supersedes the estimate.
	detPublishStorage(s, 0, 1, 200, addr, slot, common.HexToHash("0xbb"))
	if s.HasDanglingEstimates() {
		t.Fatalf("estimate is superseded; nothing dangling")
	}
	// deleteEmptyObjects=false: the account carries only storage and would
	// otherwise be pruned as EIP-158-empty, wiping the slot under test.
	if err := s.WriteBack(false); err != nil {
		t.Fatalf("WriteBack: %v", err)
	}
	if got := s.statedb.GetState(addr, slot, stateconf.SkipStateKeyTransformation()); got != common.HexToHash("0xbb") {
		t.Fatalf("write-back applied %v", got)
	}
}

// Finalization: retracted columns are skipped, balance folds against the
// baseline, and a final destruct suppresses non-balance fields.
func TestDetBlockSTMWriteBackFolds(t *testing.T) {
	addrA := common.HexToAddress("0xaaaa000000000000000000000000000000000004")
	addrB := common.HexToAddress("0xaaaa000000000000000000000000000000000005")
	slot := common.HexToHash("0x1")
	s := newSeededDetBlockSTMStateForTest(t, func(seed *state.StateDB) {
		seed.CreateAccount(addrA)
		seed.SetBalance(addrA, uint256.NewInt(1000))
	}, 8, 1)

	// addrA: delta-only history -> resolves against baseline at write-back.
	detPublishBalanceDelta(s, 1, 0, 100, addrA, false, 25)
	// A retracted storage write on addrA must not survive.
	detPublishStorage(s, 2, 0, 150, addrA, slot, common.HexToHash("0x22"))
	s.AppendEstimates(2, 0, 180)
	detPublishEmpty(s, 2, 1, 220)

	// addrB: created with fields, then destructed by a later tx.
	ws := NewTxWriteSet()
	ws.CreateAccount(addrB)
	ws.Set(addrB, NonceKey(), testStateObjectValuePtr(NewNonceValue(7)))
	ws.Set(addrB, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x55"))))
	s.Record(3, 0, 300, NewTxReadSet(), ws)
	ws = NewTxWriteSet()
	ws.DestructAccount(addrB)
	s.Record(4, 0, 400, NewTxReadSet(), ws)

	if err := s.WriteBack(true); err != nil {
		t.Fatalf("WriteBack: %v", err)
	}
	if got := s.statedb.GetBalance(addrA); got.Uint64() != 1025 {
		t.Fatalf("addrA balance %v, want 1025", got)
	}
	if got := s.statedb.GetState(addrA, slot, stateconf.SkipStateKeyTransformation()); got != (common.Hash{}) {
		t.Fatalf("retracted storage leaked: %v", got)
	}
	if s.statedb.Exist(addrB) {
		t.Fatalf("addrB must be destructed")
	}
}

// Exists resolution: destructs, re-creates, estimates, and baseline.
func TestDetBlockSTMExistence(t *testing.T) {
	addr := common.HexToAddress("0xaaaa000000000000000000000000000000000006")
	s := newDetBlockSTMStateForTest(t, 8, 1)

	// Baseline: does not exist.
	got, err := s.Exists(addr, 0, DetBlockSTMSnapshotVersion(100, 3))
	if err != nil || got.Exists || got.Version != COMMITTED_VERSION {
		t.Fatalf("baseline exists = %+v err=%v", got, err)
	}
	// tx 1 creates.
	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, NonceKey(), testStateObjectValuePtr(NewNonceValue(1)))
	s.Record(1, 0, 100, NewTxReadSet(), ws)
	got, err = s.Exists(addr, 0, DetBlockSTMSnapshotVersion(200, 3))
	if err != nil || !got.Exists || got.Version != BlockSTMVersion(1, 0) {
		t.Fatalf("post-create exists = %+v err=%v", got, err)
	}
	// tx 2 destructs.
	ws = NewTxWriteSet()
	ws.DestructAccount(addr)
	s.Record(2, 0, 300, NewTxReadSet(), ws)
	got, err = s.Exists(addr, 0, DetBlockSTMSnapshotVersion(400, 4))
	if err != nil || got.Exists || got.Version != BlockSTMVersion(2, 0) {
		t.Fatalf("post-destruct exists = %+v err=%v", got, err)
	}
	// Aborting tx 2 turns its lifecycle entry into an estimate.
	s.AppendEstimates(2, 0, 500)
	_, err = s.Exists(addr, 0, DetBlockSTMSnapshotVersion(600, 4))
	requireEstimateDep(t, err, 2)
	// A reader below tx 2 still sees the create.
	got, err = s.Exists(addr, 0, DetBlockSTMSnapshotVersion(600, 2))
	if err != nil || !got.Exists {
		t.Fatalf("reader below destruct = %+v err=%v", got, err)
	}
}

// Empty first publication reports didNotWriteNewKeys=true; growing the key
// set reports false; shrinking reports true.
func TestDetBlockSTMDidNotWriteNewKeys(t *testing.T) {
	addr := common.HexToAddress("0xaaaa000000000000000000000000000000000007")
	slotA := common.HexToHash("0xa")
	slotB := common.HexToHash("0xb")
	s := newDetBlockSTMStateForTest(t, 4, 1)

	if !s.Record(0, 0, 50, NewTxReadSet(), NewTxWriteSet()) {
		t.Fatalf("empty first publication must report didNotWriteNewKeys")
	}

	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, StorageKey(slotA), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x01"))))
	if s.Record(1, 0, 100, NewTxReadSet(), ws) {
		t.Fatalf("non-empty first publication must report new keys")
	}
	s.AppendEstimates(1, 0, 120)
	ws = NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, StorageKey(slotA), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x02"))))
	ws.Set(addr, StorageKey(slotB), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x03"))))
	if s.Record(1, 1, 150, NewTxReadSet(), ws) {
		t.Fatalf("growing key set must report new keys")
	}
	s.AppendEstimates(1, 1, 170)
	ws = NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, StorageKey(slotB), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x04"))))
	if !s.Record(1, 2, 200, NewTxReadSet(), ws) {
		t.Fatalf("shrinking key set must report didNotWriteNewKeys")
	}
}

// Column appends must be strictly gas-monotone per transaction.
func TestDetBlockSTMMonotoneAppendPanics(t *testing.T) {
	s := newDetBlockSTMStateForTest(t, 4, 1)
	addr := common.HexToAddress("0xaaaa000000000000000000000000000000000008")
	slot := common.HexToHash("0x1")
	detPublishStorage(s, 1, 0, 100, addr, slot, common.HexToHash("0x01"))
	defer func() {
		if recover() == nil {
			t.Fatalf("non-monotone append must panic")
		}
	}()
	detPublishStorage(s, 1, 1, 100, addr, slot, common.HexToHash("0x02"))
}
