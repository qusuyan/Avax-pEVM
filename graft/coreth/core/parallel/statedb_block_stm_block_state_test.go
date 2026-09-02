package parallel

import (
	"errors"
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/triedb"
	"github.com/holiman/uint256"
)

func newBlockSTMStateForTest(t *testing.T, txHashes []common.Hash, workers int) *StateDBBlockSTMBlockState {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	statedb, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("new state db: %v", err)
	}
	return NewStateDBBlockSTMBlockState(statedb, txHashes, workers)
}

func newSeededBlockSTMStateForTest(t *testing.T, seed func(*state.StateDB), txHashes []common.Hash, workers int) *StateDBBlockSTMBlockState {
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
	return NewStateDBBlockSTMBlockState(statedb, txHashes, workers)
}

func TestBlockSTMHistoryOrderedInsertAndReplacement(t *testing.T) {
	addr := common.HexToAddress("0x1111111111111111111111111111111111111111")
	slot := common.HexToHash("0x1")
	state := newBlockSTMStateForTest(t, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"),
		common.HexToHash("0x03"), common.HexToHash("0x04"),
	}, 1)

	publish := func(txIndex int, incarnation uint32, value common.Hash) {
		ws := NewTxWriteSet()
		ws.CreateAccount(addr)
		ws.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(value)))
		state.Record(txIndex, incarnation, NewTxReadSet(), ws)
	}
	// Out-of-order publication: tx 2 first, then tx 0, then tx 1.
	publish(2, 0, common.HexToHash("0xcc"))
	publish(0, 0, common.HexToHash("0xaa"))
	publish(1, 0, common.HexToHash("0xbb"))
	// Replace the in-place entry for tx 1.
	publish(1, 1, common.HexToHash("0xb2"))

	// Reader at tx 3 sees the entry from tx 2.
	got, err := state.Read(addr, StorageKey(slot), 0, BlockSTMSnapshotVersion(3))
	if err != nil {
		t.Fatalf("read at tx 3: %v", err)
	}
	if v, ok := got.Value.Storage(); !ok || v != common.HexToHash("0xcc") {
		t.Fatalf("read at tx 3 returned %v ok=%v", v, ok)
	}
	if got.Version != BlockSTMVersion(2, 0) {
		t.Fatalf("read at tx 3 returned version %d, want %d", got.Version, BlockSTMVersion(2, 0))
	}
	// Reader at tx 2 sees the latest replacement at tx 1 (incarnation 1).
	got, err = state.Read(addr, StorageKey(slot), 0, BlockSTMSnapshotVersion(2))
	if err != nil {
		t.Fatalf("read at tx 2: %v", err)
	}
	if v, ok := got.Value.Storage(); !ok || v != common.HexToHash("0xb2") {
		t.Fatalf("expected replaced value 0xb2, got %v", v)
	}
	if got.Version != BlockSTMVersion(1, 1) {
		t.Fatalf("expected replacement to bump incarnation to 1, got %d", got.Version)
	}
	// Reader at tx 1 sees only tx 0's entry.
	got, err = state.Read(addr, StorageKey(slot), 0, BlockSTMSnapshotVersion(1))
	if err != nil {
		t.Fatalf("read at tx 1: %v", err)
	}
	if v, ok := got.Value.Storage(); !ok || v != common.HexToHash("0xaa") {
		t.Fatalf("read at tx 1 returned %v", v)
	}
	if got.Version != BlockSTMVersion(0, 0) {
		t.Fatalf("read at tx 1 returned version %d", got.Version)
	}
}

func TestBlockSTMRetractsKeysRemovedAcrossIncarnations(t *testing.T) {
	addr := common.HexToAddress("0x2222222222222222222222222222222222222222")
	slotA := common.HexToHash("0xa")
	slotB := common.HexToHash("0xb")
	state := newBlockSTMStateForTest(t, []common.Hash{common.HexToHash("0x01"), common.HexToHash("0x02")}, 1)

	// Incarnation 0 writes both slots.
	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, StorageKey(slotA), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xa1"))))
	ws.Set(addr, StorageKey(slotB), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xb1"))))
	state.Record(0, 0, NewTxReadSet(), ws)

	// Incarnation 1 only writes slotA. slotB should be retracted from the history.
	ws = NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, StorageKey(slotA), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xa2"))))
	state.Record(0, 1, NewTxReadSet(), ws)

	// Reader after tx 0 reads slotA from inc 1, and the baseline (zero) for slotB.
	got, err := state.Read(addr, StorageKey(slotA), 0, BlockSTMSnapshotVersion(1))
	if err != nil {
		t.Fatalf("read slotA: %v", err)
	}
	if v, ok := got.Value.Storage(); !ok || v != common.HexToHash("0xa2") {
		t.Fatalf("slotA expected 0xa2, got %v", v)
	}
	if got.Version != BlockSTMVersion(0, 1) {
		t.Fatalf("slotA expected version (0,1), got %d", got.Version)
	}
	got, err = state.Read(addr, StorageKey(slotB), 0, BlockSTMSnapshotVersion(1))
	if err != nil {
		t.Fatalf("read slotB: %v", err)
	}
	// The retracted slotB write is gone from the field history, but the
	// account was created in-block at (0,1): the lifecycle rule resolves the
	// read to empty AT THE CREATE'S VERSION rather than falling through to
	// the baseline. This keeps the read canonically correct when the
	// baseline holds a pre-create value, and makes the read depend on the
	// create so it invalidates if a re-execution retracts the CreateAccount.
	if got.Version != BlockSTMVersion(0, 1) {
		t.Fatalf("slotB should resolve to the create's version, got version %d", got.Version)
	}
	if v, ok := got.Value.Storage(); ok && v != (common.Hash{}) {
		t.Fatalf("slotB should read empty under the in-block create, got %v", v)
	}
}

func TestBlockSTMEstimateSurfacesAsErrEstimateDependency(t *testing.T) {
	addr := common.HexToAddress("0x3333333333333333333333333333333333333333")
	slot := common.HexToHash("0x1")
	state := newBlockSTMStateForTest(t, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"), common.HexToHash("0x03"),
	}, 2)

	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x1234"))))
	state.Record(0, 0, NewTxReadSet(), ws)

	// Convert the publish into an Estimate marker.
	if highest := state.ConvertWritesToEstimates(0); highest != 0 {
		t.Fatalf("expected highest incarnation 0, got %d", highest)
	}

	// Reader at tx 1 hits the estimate; the block state must surface the
	// dependency through ErrEstimateDependency so the caller (BaseTxnState) can
	// record it on its txState.
	got, err := state.Read(addr, StorageKey(slot), 1, BlockSTMSnapshotVersion(1))
	var depErr *ErrEstimateDependency
	if !errors.As(err, &depErr) {
		t.Fatalf("expected *ErrEstimateDependency, got err=%v value=%+v", err, got)
	}
	if depErr.BlockingTx != 0 {
		t.Fatalf("expected dependency on tx 0, got tx %d", depErr.BlockingTx)
	}
	if got != nil {
		t.Fatalf("estimate-blocked read must return nil value alongside the error, got %+v", got)
	}
}

func TestBlockSTMValidateReadSetDetectsChangedPredecessor(t *testing.T) {
	addr := common.HexToAddress("0x4444444444444444444444444444444444444444")
	slot := common.HexToHash("0x2")
	state := newBlockSTMStateForTest(t, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"), common.HexToHash("0x03"),
	}, 1)

	// Tx 0 publishes and tx 1 reads at snapshot 1 then publishes its own write.
	ws0 := NewTxWriteSet()
	ws0.CreateAccount(addr)
	ws0.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x1"))))
	state.Record(0, 0, NewTxReadSet(), ws0)

	rs1 := NewTxReadSet()
	read1, err := state.Read(addr, StorageKey(slot), 0, BlockSTMSnapshotVersion(1))
	if err != nil {
		t.Fatalf("read at tx 1: %v", err)
	}
	cache := rs1.GetObjectVersionCache(addr, StorageKey(slot))
	*cache = read1
	state.Record(1, 0, rs1, NewTxWriteSet())

	// Validation should pass: nothing changed.
	if !state.ValidateReadSetAt(1, 0) {
		t.Fatal("expected initial validation to succeed")
	}

	// Tx 0 re-executes with a different value; tx 1's read becomes stale.
	ws0re := NewTxWriteSet()
	ws0re.CreateAccount(addr)
	ws0re.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x2"))))
	state.Record(0, 1, NewTxReadSet(), ws0re)

	if state.ValidateReadSetAt(1, 0) {
		t.Fatal("expected validation to fail after predecessor changed")
	}
}

func TestBlockSTMConvertWritesToEstimatesReportsHighestIncarnation(t *testing.T) {
	addr := common.HexToAddress("0x5555555555555555555555555555555555555555")
	state := newBlockSTMStateForTest(t, []common.Hash{common.HexToHash("0x01")}, 1)

	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(10))))
	state.Record(0, 3, NewTxReadSet(), ws)

	if got := state.ConvertWritesToEstimates(0); got != 3 {
		t.Fatalf("expected highest incarnation 3, got %d", got)
	}
	if !state.HasEstimates() {
		t.Fatal("expected estimate to be present after conversion")
	}

	// A subsequent re-publish replaces the estimate with a concrete value.
	ws = NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(11))))
	state.Record(0, 4, NewTxReadSet(), ws)
	if state.HasEstimates() {
		t.Fatal("expected estimate to be cleared after re-publish")
	}
}

func TestBlockSTMFinalizationRejectsRemainingEstimates(t *testing.T) {
	addr := common.HexToAddress("0x6666666666666666666666666666666666666666")
	state := newBlockSTMStateForTest(t, []common.Hash{common.HexToHash("0x01")}, 1)

	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(7))))
	state.Record(0, 0, NewTxReadSet(), ws)
	state.ConvertWritesToEstimates(0)

	if err := state.WriteBack(true); err == nil {
		t.Fatal("expected finalization to reject remaining estimate")
	}
}

func TestBlockSTMRecordAcceptsBalanceWriteDelta(t *testing.T) {
	// The original BlockSTM milestone panicked on BalanceWriteDelta. With the
	// delta-aware path (see doc/block_stm_delta_design.md) Record must
	// accept Delta entries unmodified; a successor read aggregates them
	// against the baseline.
	addr := common.HexToAddress("0x7777777777777777777777777777777777777777")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(100))
	}, []common.Hash{common.HexToHash("0x01"), common.HexToHash("0x02")}, 1)

	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(3))))
	state.Record(0, 0, NewTxReadSet(), ws)

	// Reader at tx 1 should observe baseline + delta = 103.
	got, err := state.Read(addr, BalanceKey(), 0, BlockSTMSnapshotVersion(1))
	if err != nil {
		t.Fatalf("read after delta record: %v", err)
	}
	resolved, ok := got.Value.Balance()
	if !ok {
		t.Fatalf("balance read should return a resolved Set, got %#v", got.Value)
	}
	if resolved.Uint64() != 103 {
		t.Fatalf("expected resolved balance 103, got %s", resolved)
	}
}

func TestBlockSTMFinalizationApplyOrderUsesLatestTxIndex(t *testing.T) {
	addr := common.HexToAddress("0x8888888888888888888888888888888888888888")
	slot := common.HexToHash("0xff")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(1))
	}, []common.Hash{common.HexToHash("0x01"), common.HexToHash("0x02"), common.HexToHash("0x03")}, 1)

	publish := func(txIndex int, value common.Hash) {
		ws := NewTxWriteSet()
		ws.CreateAccount(addr)
		ws.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(value)))
		state.Record(txIndex, 0, NewTxReadSet(), ws)
	}
	publish(0, common.HexToHash("0x10"))
	publish(2, common.HexToHash("0x30"))
	publish(1, common.HexToHash("0x20"))

	if err := state.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if got := state.statedb.GetState(addr, slot); got != common.HexToHash("0x30") {
		t.Fatalf("finalized storage should be tx2's value, got %v", got)
	}
}

func TestBlockSTMFinalizationDiscardsWritesBeforeCreate(t *testing.T) {
	// Tx 0 writes a storage slot to a non-existent address (which auto-creates
	// the account via BaseTxnState semantics). Tx 1 destructs and recreates
	// the account: a Create at tx 1 must reset all non-balance fields written
	// at tx 0 so finalization mirrors sequential semantics.
	addr := common.HexToAddress("0xa1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1")
	slot := common.HexToHash("0x1")
	state := newBlockSTMStateForTest(t, []common.Hash{common.HexToHash("0x01"), common.HexToHash("0x02")}, 1)

	ws0 := NewTxWriteSet()
	ws0.CreateAccount(addr)
	ws0.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xdead"))))
	state.Record(0, 0, NewTxReadSet(), ws0)

	ws1 := NewTxWriteSet()
	ws1.DestructAccount(addr) // destruct sets balance to 0 and lifecycle=destructed
	ws1.CreateAccount(addr)   // re-create on top
	state.Record(1, 0, NewTxReadSet(), ws1)

	if err := state.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	// After re-create, the slot should be zero — tx 0's write predates the
	// final Create lifecycle entry and must be discarded.
	if got := state.statedb.GetState(addr, slot); got != (common.Hash{}) {
		t.Fatalf("storage slot should be reset after re-create, got %v", got)
	}
}

func TestBlockSTMFinalizationSkipsFieldsAfterDestruct(t *testing.T) {
	// Tx 0 writes balance + storage to a non-existent account. Tx 1 destructs.
	// Storage must not persist past the destruct.
	addr := common.HexToAddress("0xa2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2")
	slot := common.HexToHash("0x2")
	state := newBlockSTMStateForTest(t, []common.Hash{common.HexToHash("0x01"), common.HexToHash("0x02")}, 1)

	ws0 := NewTxWriteSet()
	ws0.CreateAccount(addr)
	ws0.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(50))))
	ws0.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xbeef"))))
	state.Record(0, 0, NewTxReadSet(), ws0)

	ws1 := NewTxWriteSet()
	ws1.DestructAccount(addr)
	state.Record(1, 0, NewTxReadSet(), ws1)

	if err := state.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if state.statedb.Exist(addr) {
		t.Fatalf("destructed account should not exist post-finalization")
	}
}

func TestBlockSTMConvertWritesToEstimatesPanicsBeforePublication(t *testing.T) {
	state := newBlockSTMStateForTest(t, []common.Hash{common.HexToHash("0x01")}, 1)
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic when converting writes for a tx that never published")
		}
	}()
	state.ConvertWritesToEstimates(0)
}

func TestBlockSTMApplyWriteSetPanics(t *testing.T) {
	state := newBlockSTMStateForTest(t, []common.Hash{common.HexToHash("0x01")}, 1)
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic from BlockSTM block state's ApplyWriteSet")
		}
	}()
	_ = state.ApplyWriteSet(0, BlockSTMSnapshotVersion(0), 0, NewTxWriteSet())
}

// ========== Delta-aware path (doc/block_stm_delta_design.md) ==========

func TestBlockSTMDeltaAggregatesAgainstBaseline(t *testing.T) {
	addr := common.HexToAddress("0xd1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(1000))
	}, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"),
		common.HexToHash("0x03"), common.HexToHash("0x04"),
	}, 1)

	publishDelta := func(txIndex int, negative bool, amount uint64) {
		ws := NewTxWriteSet()
		ws.CreateAccount(addr)
		ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(negative, uint256.NewInt(amount))))
		state.Record(txIndex, 0, NewTxReadSet(), ws)
	}
	publishDelta(0, false, 30) // +30 → 1030
	publishDelta(1, true, 5)   // -5  → 1025
	publishDelta(2, false, 10) // +10 → 1035

	// Reader at tx 3 should see baseline (1000) + 30 - 5 + 10 = 1035.
	got, err := state.Read(addr, BalanceKey(), 0, BlockSTMSnapshotVersion(3))
	if err != nil {
		t.Fatalf("balance read: %v", err)
	}
	resolved, ok := got.Value.Balance()
	if !ok {
		t.Fatalf("expected resolved Set value, got %#v", got.Value)
	}
	if resolved.Uint64() != 1035 {
		t.Fatalf("expected resolved balance 1035, got %s", resolved)
	}
	if got.Version != BlockSTMVersion(2, 0) {
		t.Fatalf("expected latest version (2,0), got %d", got.Version)
	}
}

func TestBlockSTMDeltaExactCancellationResolvesAgainstBaseline(t *testing.T) {
	// Two opposing deltas of equal magnitude exactly cancel: mergeBalanceWrites
	// returns (nil, false) for the (Delta+5, Delta-5) merge. The aggregator must
	// still resolve against baseline (because the deltas net to zero, the
	// effective balance equals baseline) — NOT short-circuit to Set(0). The
	// sequential reference's outcome is baseline after AddBalance(+5) followed
	// by SubBalance(5), so a successor reading at tx 2 must observe baseline.
	addr := common.HexToAddress("0xc0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(1000))
	}, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"), common.HexToHash("0x03"),
	}, 1)

	publishDelta := func(txIndex int, negative bool, amount uint64) {
		ws := NewTxWriteSet()
		ws.CreateAccount(addr)
		ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(negative, uint256.NewInt(amount))))
		state.Record(txIndex, 0, NewTxReadSet(), ws)
	}
	publishDelta(0, false, 5) // +5
	publishDelta(1, true, 5)  // -5 (exact cancel)

	got, err := state.Read(addr, BalanceKey(), 0, BlockSTMSnapshotVersion(2))
	if err != nil {
		t.Fatalf("balance read: %v", err)
	}
	resolved, ok := got.Value.Balance()
	if !ok {
		t.Fatalf("expected resolved Set value, got %#v", got.Value)
	}
	if resolved.Uint64() != 1000 {
		t.Fatalf("exact-cancel deltas must resolve to baseline 1000, got %s (Set(0) is the buggy short-circuit)", resolved)
	}
}

func TestBlockSTMDeltaSetTerminatorResetsAggregator(t *testing.T) {
	// A Set entry mid-history acts as a terminator: any deltas BELOW the Set
	// are discarded, and aggregation resumes with the Set's value as the new
	// base. This mirrors the WriteOp::Set / WriteOp::Inc folding in
	// parallel-exec.
	addr := common.HexToAddress("0xd2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2d2")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(1000))
	}, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"),
		common.HexToHash("0x03"), common.HexToHash("0x04"),
	}, 1)

	publish := func(txIndex int, value StateObjectValue) {
		ws := NewTxWriteSet()
		ws.CreateAccount(addr)
		ws.Set(addr, BalanceKey(), testStateObjectValuePtr(value))
		state.Record(txIndex, 0, NewTxReadSet(), ws)
	}
	publish(0, NewBalanceDeltaValue(false, uint256.NewInt(50))) // +50 (will be reset)
	publish(1, NewBalanceSetValue(uint256.NewInt(7)))           // SET 7 (terminator)
	publish(2, NewBalanceDeltaValue(false, uint256.NewInt(3)))  // +3
	publish(3, NewBalanceDeltaValue(true, uint256.NewInt(2)))   // -2

	// Reader at tx 4: terminator at tx 1 wipes the +50 from tx 0; result =
	// 7 + 3 - 2 = 8.
	got, err := state.Read(addr, BalanceKey(), 0, BlockSTMSnapshotVersion(4))
	if err != nil {
		t.Fatalf("balance read: %v", err)
	}
	resolved, _ := got.Value.Balance()
	if resolved.Uint64() != 8 {
		t.Fatalf("expected 8 after Set terminator + later deltas, got %s", resolved)
	}
}

func TestBlockSTMDeltaEstimateBlocksAggregatedRead(t *testing.T) {
	addr := common.HexToAddress("0xd3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(100))
	}, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"), common.HexToHash("0x03"),
	}, 2)

	// Two delta writers, then convert tx 1's writes to estimates.
	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(5))))
	state.Record(0, 0, NewTxReadSet(), ws)
	ws = NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(true, uint256.NewInt(2))))
	state.Record(1, 0, NewTxReadSet(), ws)
	state.ConvertWritesToEstimates(1)

	// Reader at tx 2 must observe the estimate dependency on tx 1, surfaced as
	// ErrEstimateDependency.
	got, err := state.Read(addr, BalanceKey(), 0, BlockSTMSnapshotVersion(2))
	var depErr *ErrEstimateDependency
	if !errors.As(err, &depErr) {
		t.Fatalf("expected *ErrEstimateDependency, got err=%v value=%+v", err, got)
	}
	if depErr.BlockingTx != 1 {
		t.Fatalf("expected dependency on tx 1, got tx %d", depErr.BlockingTx)
	}
	if got != nil {
		t.Fatalf("estimate-blocked read must return nil value alongside the error, got %+v", got)
	}
}

func TestBlockSTMDeltaValidationDetectsInsertedPredecessor(t *testing.T) {
	// Regression test for the documented value-comparison fix: an EARLIER
	// predecessor publishing a new delta below the recorded latest version
	// changes the aggregated balance but does not change the latest
	// contributing version. Without value comparison, validation would
	// falsely pass.
	addr := common.HexToAddress("0xd4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(100))
	}, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"),
		common.HexToHash("0x03"), common.HexToHash("0x04"),
	}, 1)

	// Tx 2 publishes +10. Tx 3 reads, recording (latest=tx2_v0, value=110).
	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(10))))
	state.Record(2, 0, NewTxReadSet(), ws)

	rs3 := NewTxReadSet()
	read3, err := state.Read(addr, BalanceKey(), 0, BlockSTMSnapshotVersion(3))
	if err != nil {
		t.Fatalf("read at tx 3: %v", err)
	}
	cache := rs3.GetObjectVersionCache(addr, BalanceKey())
	*cache = read3
	state.Record(3, 0, rs3, NewTxWriteSet())

	if !state.ValidateReadSetAt(3, 0) {
		t.Fatal("expected initial validation to pass")
	}

	// Tx 0 inserts +25 below the recorded latest. Latest version (tx2_v0) is
	// unchanged, but the aggregated value is now 100 + 25 + 10 = 135 ≠ 110.
	ws = NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(25))))
	state.Record(0, 0, NewTxReadSet(), ws)

	if state.ValidateReadSetAt(3, 0) {
		t.Fatal("expected validation to fail after earlier predecessor changed the aggregated value")
	}
}

func TestBlockSTMDeltaValidationDetectsLatestVersionChange(t *testing.T) {
	addr := common.HexToAddress("0xd5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5d5")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(100))
	}, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"),
		common.HexToHash("0x03"), common.HexToHash("0x04"),
	}, 1)

	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(10))))
	state.Record(2, 0, NewTxReadSet(), ws)

	rs3 := NewTxReadSet()
	read3, _ := state.Read(addr, BalanceKey(), 0, BlockSTMSnapshotVersion(3))
	cache := rs3.GetObjectVersionCache(addr, BalanceKey())
	*cache = read3
	state.Record(3, 0, rs3, NewTxWriteSet())

	// Tx 2 re-executes with a different delta amount → bumps incarnation and
	// changes the aggregated value.
	ws = NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(7))))
	state.Record(2, 1, NewTxReadSet(), ws)

	if state.ValidateReadSetAt(3, 0) {
		t.Fatal("expected validation to fail when latest predecessor's incarnation changed")
	}
}

func TestBlockSTMDeltaFinalizationAggregatesAcrossDeltaOnlyHistory(t *testing.T) {
	addr := common.HexToAddress("0xd6d6d6d6d6d6d6d6d6d6d6d6d6d6d6d6d6d6d6d6")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(50))
	}, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"), common.HexToHash("0x03"),
	}, 1)

	publishDelta := func(txIndex int, negative bool, amount uint64) {
		ws := NewTxWriteSet()
		ws.CreateAccount(addr)
		ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(negative, uint256.NewInt(amount))))
		state.Record(txIndex, 0, NewTxReadSet(), ws)
	}
	publishDelta(0, false, 100) // +100
	publishDelta(1, true, 30)   // -30
	publishDelta(2, false, 5)   // +5

	if err := state.WriteBack(true); err != nil {
		t.Fatalf("writeback: %v", err)
	}
	got := state.statedb.GetBalance(addr)
	if got.Uint64() != 125 { // 50 + 100 - 30 + 5
		t.Fatalf("expected finalized balance 125, got %s", got)
	}
}

func TestBlockSTMDeltaFinalizationHandlesMixedSetAndDeltaSequence(t *testing.T) {
	addr := common.HexToAddress("0xd7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7d7")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(1))
	}, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"),
		common.HexToHash("0x03"), common.HexToHash("0x04"),
	}, 1)

	publish := func(txIndex int, value StateObjectValue) {
		ws := NewTxWriteSet()
		ws.CreateAccount(addr)
		ws.Set(addr, BalanceKey(), testStateObjectValuePtr(value))
		state.Record(txIndex, 0, NewTxReadSet(), ws)
	}
	publish(0, NewBalanceDeltaValue(false, uint256.NewInt(50))) // +50 (discarded by Set@1)
	publish(1, NewBalanceSetValue(uint256.NewInt(200)))         // SET 200
	publish(2, NewBalanceDeltaValue(true, uint256.NewInt(40)))  // -40 → 160
	publish(3, NewBalanceSetValue(uint256.NewInt(7)))           // SET 7

	if err := state.WriteBack(true); err != nil {
		t.Fatalf("writeback: %v", err)
	}
	got := state.statedb.GetBalance(addr)
	if got.Uint64() != 7 { // last Set wins
		t.Fatalf("expected finalized balance 7, got %s", got)
	}
}

func TestBlockSTMDeltaSetClearsPriorEstimateDependency(t *testing.T) {
	// Regression: a Set entry that post-dates an Estimate must wipe the
	// estimate signal, mirroring parallel-exec's
	// `estimate_mark = None` reset on Set. Otherwise the executor falsely
	// blocks on the cleared predecessor.
	addr := common.HexToAddress("0xddd0000000000000000000000000000000000001")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(10))
	}, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"),
		common.HexToHash("0x03"), common.HexToHash("0x04"),
	}, 1)

	// Tx 1 publishes a delta that is then converted to an Estimate.
	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(5))))
	state.Record(1, 0, NewTxReadSet(), ws)
	state.ConvertWritesToEstimates(1)

	// Tx 2 publishes a Set(99) — overrides everything before it.
	ws = NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(99))))
	state.Record(2, 0, NewTxReadSet(), ws)

	// Reader at tx 3 must see the Set(99), NOT a dependency on tx 1: a Set
	// terminator clears the running estimate-dep state in aggregateBalanceBefore.
	got, err := state.Read(addr, BalanceKey(), 0, BlockSTMSnapshotVersion(3))
	if err != nil {
		t.Fatalf("Set after Estimate should clear the estimate dependency, got err: %v", err)
	}
	resolved, _ := got.Value.Balance()
	if resolved.Uint64() != 99 {
		t.Fatalf("expected resolved 99 (post-Set), got %s", resolved)
	}
}

func TestBlockSTMDeltaBareCreateAfterSetMatchesSequential(t *testing.T) {
	// Regression for a reviewer concern: a bare CreateAccount published after
	// a SetBalance should NOT cause divergence between the BlockSTM fold and
	// SequentialBlockState's WriteBack. libevm's CreateAccount preserves the
	// pre-existing balance, so both paths leave the account at the latest Set.
	addr := common.HexToAddress("0xfeeefeeefeeefeeefeeefeeefeeefeeefeeefeee")
	makeState := func() *state.StateDB {
		db := rawdb.NewMemoryDatabase()
		tdb := triedb.NewDatabase(db, nil)
		seedState, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
		seedState.CreateAccount(addr)
		seedState.SetBalance(addr, uint256.NewInt(50))
		root, _ := seedState.Commit(0, true)
		_ = tdb.Commit(root, false)
		statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
		return statedb
	}

	seqStateDB := makeState()
	seqBlock := NewSequentialBlockState(seqStateDB)
	ws0 := NewTxWriteSet()
	ws0.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(100))))
	if err := seqBlock.ApplyWriteSet(0, 1, 0, ws0); err != nil {
		t.Fatal(err)
	}
	ws1 := NewTxWriteSet()
	ws1.CreateAccount(addr)
	if err := seqBlock.ApplyWriteSet(1, 2, 0, ws1); err != nil {
		t.Fatal(err)
	}
	seqRoot, _ := seqStateDB.Commit(0, true)
	seqBalance := seqStateDB.GetBalance(addr)

	stmStateDB := makeState()
	stmBlock := NewStateDBBlockSTMBlockState(stmStateDB, []common.Hash{
		common.HexToHash("0x01"), common.HexToHash("0x02"),
	}, 1)
	stmBlock.Record(0, 0, NewTxReadSet(), ws0)
	ws1b := NewTxWriteSet()
	ws1b.CreateAccount(addr)
	stmBlock.Record(1, 0, NewTxReadSet(), ws1b)
	if err := stmBlock.WriteBack(true); err != nil {
		t.Fatal(err)
	}
	stmRoot, _ := stmStateDB.Commit(0, true)
	stmBalance := stmStateDB.GetBalance(addr)

	if seqRoot != stmRoot || seqBalance.Cmp(stmBalance) != 0 {
		t.Fatalf("sequential vs block-stm divergence: seq root=%v balance=%s, stm root=%v balance=%s", seqRoot, seqBalance, stmRoot, stmBalance)
	}
}

func TestBlockSTMDeltaFinalizationContinuesToRejectEstimates(t *testing.T) {
	addr := common.HexToAddress("0xd8d8d8d8d8d8d8d8d8d8d8d8d8d8d8d8d8d8d8d8")
	state := newSeededBlockSTMStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(10))
	}, []common.Hash{common.HexToHash("0x01")}, 1)

	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(3))))
	state.Record(0, 0, NewTxReadSet(), ws)
	state.ConvertWritesToEstimates(0)

	if err := state.WriteBack(true); err == nil {
		t.Fatal("expected finalization to reject remaining estimate even on a delta-only history")
	}
}

func TestBlockSTMVersionRoundTrip(t *testing.T) {
	cases := []struct {
		txIndex     int
		incarnation uint32
	}{
		{0, 0}, {0, 7}, {3, 0}, {3, 5}, {1234, 99},
	}
	for _, c := range cases {
		v := BlockSTMVersion(c.txIndex, c.incarnation)
		if v == COMMITTED_VERSION {
			t.Fatalf("version (%d,%d) collided with COMMITTED_VERSION", c.txIndex, c.incarnation)
		}
		if got := blockSTMTxIndexFromVersion(v); got != c.txIndex {
			t.Fatalf("decoded txIndex = %d, want %d", got, c.txIndex)
		}
		if got := blockSTMIncarnationFromVersion(v); got != c.incarnation {
			t.Fatalf("decoded incarnation = %d, want %d", got, c.incarnation)
		}
	}
	// snapshot for tx t excludes any version published by tx >= t.
	for txIndex := 0; txIndex < 4; txIndex++ {
		snap := BlockSTMSnapshotVersion(txIndex)
		if txIndex > 0 {
			if snap <= BlockSTMVersion(txIndex-1, ^uint32(0)) {
				t.Fatalf("snapshot for tx %d should be greater than the largest predecessor version", txIndex)
			}
		}
		if snap > BlockSTMVersion(txIndex, 0) {
			t.Fatalf("snapshot for tx %d should be <= its own first publication", txIndex)
		}
	}
}
