package parallel

import (
	"sync"
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/triedb"
	"github.com/holiman/uint256"
)

func newMVCCBlockStateForTest(t *testing.T, txHashes []common.Hash, workerCount int) *StateDBMVCCBlockState {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	statedb, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("failed to create state db: %v", err)
	}
	return NewStateDBMVCCBlockState(statedb, txHashes, workerCount, nil)
}

func newSeededMVCCBlockStateForTest(t *testing.T, seed func(*state.StateDB), txHashes []common.Hash, workerCount int) *StateDBMVCCBlockState {
	t.Helper()
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("failed to create seed state db: %v", err)
	}
	seed(seedState)
	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("failed to commit seed state: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("failed to commit trie db: %v", err)
	}
	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("failed to recreate state db from root: %v", err)
	}
	return NewStateDBMVCCBlockState(statedb, txHashes, workerCount, nil)
}

func testMVCCVersion(gas uint64, txOrder uint32) ObjectVersion {
	return ObjectVersion(gas<<32 | uint64(txOrder))
}

func TestStateDBMVCCBlockStateReadAtVersionReturnsNewestPredecessor(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
	}
	blockState := newMVCCBlockStateForTest(t, txHashes, 1)
	addr := common.HexToAddress("0x1000000000000000000000000000000000000001")
	slot := common.HexToHash("0x01")

	ws0 := NewTxWriteSet()
	ws0.CreateAccount(addr)
	ws0.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x1111"))))
	if err := blockState.ApplyWriteSet(0, 10, 0, ws0); err != nil {
		t.Fatalf("failed to apply first write-set: %v", err)
	}

	ws1 := NewTxWriteSet()
	ws1.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x2222"))))
	if err := blockState.ApplyWriteSet(1, 20, 0, ws1); err != nil {
		t.Fatalf("failed to apply second write-set: %v", err)
	}

	value, err := blockState.Read(addr, StorageKey(slot), 0, 15)
	if err != nil {
		t.Fatalf("snapshot read failed: %v", err)
	}
	storageValue, ok := value.Value.Storage()
	if !ok || storageValue != common.HexToHash("0x1111") {
		t.Fatalf("unexpected predecessor storage value: got %x", storageValue)
	}
	if value.Version != 10 {
		t.Fatalf("unexpected predecessor version: got %d want 10", value.Version)
	}

	value, err = blockState.Read(addr, StorageKey(slot), 0, 25)
	if err != nil {
		t.Fatalf("later snapshot read failed: %v", err)
	}
	storageValue, ok = value.Value.Storage()
	if !ok || storageValue != common.HexToHash("0x2222") {
		t.Fatalf("unexpected latest storage value: got %x", storageValue)
	}
	if value.Version != 20 {
		t.Fatalf("unexpected latest version: got %d want 20", value.Version)
	}
}

func TestStateDBMVCCBlockStateSameGasVersionsOrderedByTxIndex(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
	}
	blockState := newMVCCBlockStateForTest(t, txHashes, 1)
	addr := common.HexToAddress("0x1000000000000000000000000000000000000002")
	slot := common.HexToHash("0x02")

	ws0 := NewTxWriteSet()
	ws0.CreateAccount(addr)
	ws0.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xaaaa"))))
	if err := blockState.ApplyWriteSet(0, testMVCCVersion(7, 1), 0, ws0); err != nil {
		t.Fatalf("failed to apply first same-gas write-set: %v", err)
	}

	ws1 := NewTxWriteSet()
	ws1.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xbbbb"))))
	if err := blockState.ApplyWriteSet(1, testMVCCVersion(7, 2), 0, ws1); err != nil {
		t.Fatalf("failed to apply second same-gas write-set: %v", err)
	}

	value, err := blockState.Read(addr, StorageKey(slot), 0, testMVCCVersion(7, 0))
	if err != nil {
		t.Fatalf("strict same-gas cutoff read failed: %v", err)
	}
	storageValue, ok := value.Value.Storage()
	if ok && storageValue != (common.Hash{}) {
		t.Fatalf("expected same-gas cutoff to exclude committed writes, got %x", storageValue)
	}
	if value.Version != COMMITTED_VERSION {
		t.Fatalf("expected committed baseline version for strict cutoff, got %d", value.Version)
	}

	value, err = blockState.Read(addr, StorageKey(slot), 0, testMVCCVersion(7, 2))
	if err != nil {
		t.Fatalf("intermediate same-gas read failed: %v", err)
	}
	storageValue, ok = value.Value.Storage()
	if !ok || storageValue != common.HexToHash("0xaaaa") {
		t.Fatalf("expected lower txIndex predecessor at same gas, got %x", storageValue)
	}

	value, err = blockState.Read(addr, StorageKey(slot), 0, testMVCCVersion(7, 3))
	if err != nil {
		t.Fatalf("later same-gas read failed: %v", err)
	}
	storageValue, ok = value.Value.Storage()
	if !ok || storageValue != common.HexToHash("0xbbbb") {
		t.Fatalf("expected higher txIndex write to become visible later, got %x", storageValue)
	}
}

func TestStateDBMVCCBlockStateValidateReadSetFailsWhenNewPredecessorAppears(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
	}
	blockState := newMVCCBlockStateForTest(t, txHashes, 1)
	addr := common.HexToAddress("0x1000000000000000000000000000000000000003")
	slot := common.HexToHash("0x03")

	ws0 := NewTxWriteSet()
	ws0.CreateAccount(addr)
	ws0.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x1111"))))
	if err := blockState.ApplyWriteSet(0, 10, 0, ws0); err != nil {
		t.Fatalf("failed to apply initial write-set: %v", err)
	}

	readSet := NewTxReadSet()
	value, err := blockState.Read(addr, StorageKey(slot), 0, 30)
	if err != nil {
		t.Fatalf("snapshot read failed: %v", err)
	}
	cache := readSet.GetObjectVersionCache(addr, StorageKey(slot))
	*cache = value

	ws1 := NewTxWriteSet()
	ws1.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x2222"))))
	if err := blockState.ApplyWriteSet(1, 20, 0, ws1); err != nil {
		t.Fatalf("failed to apply predecessor-changing write-set: %v", err)
	}

	if blockState.ValidateReadSet(readSet, 30, 0) {
		t.Fatal("expected validation failure after a new predecessor became visible")
	}
}

func TestStateDBMVCCBlockStateValidateReadSetIgnoresWritesAtOrAfterSnapshot(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
	}
	blockState := newMVCCBlockStateForTest(t, txHashes, 1)
	addr := common.HexToAddress("0x1000000000000000000000000000000000000004")
	slot := common.HexToHash("0x04")

	ws0 := NewTxWriteSet()
	ws0.CreateAccount(addr)
	ws0.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x1111"))))
	if err := blockState.ApplyWriteSet(0, 10, 0, ws0); err != nil {
		t.Fatalf("failed to apply initial write-set: %v", err)
	}

	readSet := NewTxReadSet()
	value, err := blockState.Read(addr, StorageKey(slot), 0, 20)
	if err != nil {
		t.Fatalf("snapshot read failed: %v", err)
	}
	cache := readSet.GetObjectVersionCache(addr, StorageKey(slot))
	*cache = value

	ws1 := NewTxWriteSet()
	ws1.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x2222"))))
	if err := blockState.ApplyWriteSet(1, 20, 0, ws1); err != nil {
		t.Fatalf("failed to apply later write-set: %v", err)
	}

	if !blockState.ValidateReadSet(readSet, 20, 0) {
		t.Fatal("expected validation success because equal-or-later versions are outside the snapshot")
	}
}

func TestStateDBMVCCBlockStateReadResolvesMergedBalanceDeltaAgainstCommittedState(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
	}
	addr := common.HexToAddress("0x10000000000000000000000000000000000000b1")
	blockState := newSeededMVCCBlockStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(10))
	}, txHashes, 1)

	ws0 := NewTxWriteSet()
	ws0.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(3))))
	if err := blockState.ApplyWriteSet(0, 10, 0, ws0); err != nil {
		t.Fatalf("failed to apply first balance delta: %v", err)
	}

	ws1 := NewTxWriteSet()
	ws1.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(true, uint256.NewInt(1))))
	if err := blockState.ApplyWriteSet(1, 20, 0, ws1); err != nil {
		t.Fatalf("failed to apply second balance delta: %v", err)
	}

	value, err := blockState.Read(addr, BalanceKey(), 0, 30)
	if err != nil {
		t.Fatalf("balance snapshot read failed: %v", err)
	}
	balance, ok := value.Value.Balance()
	if !ok || balance.Cmp(uint256.NewInt(12)) != 0 {
		t.Fatalf("expected merged visible balance 12, got %v", balance)
	}
	if value.Version != 20 {
		t.Fatalf("expected latest merged balance version 20, got %d", value.Version)
	}
}

func TestStateDBMVCCBlockStateWriteBackMaterializesMergedBalanceDelta(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
	}
	addr := common.HexToAddress("0x10000000000000000000000000000000000000b2")
	blockState := newSeededMVCCBlockStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(10))
	}, txHashes, 1)

	ws0 := NewTxWriteSet()
	ws0.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(3))))
	if err := blockState.ApplyWriteSet(0, 10, 0, ws0); err != nil {
		t.Fatalf("failed to apply first balance delta: %v", err)
	}

	ws1 := NewTxWriteSet()
	ws1.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(true, uint256.NewInt(1))))
	if err := blockState.ApplyWriteSet(1, 20, 0, ws1); err != nil {
		t.Fatalf("failed to apply second balance delta: %v", err)
	}

	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if got := blockState.statedb.GetBalance(addr); got.Cmp(uint256.NewInt(12)) != 0 {
		t.Fatalf("unexpected final merged balance after writeback: %s", got)
	}
}

func TestStateDBMVCCBlockStateRecreatedAccountReadsResetNonBalanceState(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
	}
	addr := common.HexToAddress("0x1000000000000000000000000000000000000005")
	slot := common.HexToHash("0x05")
	blockState := newSeededMVCCBlockStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(9))
		statedb.SetNonce(addr, 7)
		statedb.SetCode(addr, []byte{0x60, 0x01})
		statedb.SetState(addr, slot, common.HexToHash("0xabcd"))
	}, txHashes, 1)

	ws0 := NewTxWriteSet()
	ws0.DestructAccount(addr)
	if err := blockState.ApplyWriteSet(0, 10, 0, ws0); err != nil {
		t.Fatalf("failed to apply destruct write-set: %v", err)
	}

	ws1 := NewTxWriteSet()
	ws1.CreateAccount(addr)
	if err := blockState.ApplyWriteSet(1, 20, 0, ws1); err != nil {
		t.Fatalf("failed to apply recreate write-set: %v", err)
	}

	nonceValue, err := blockState.Read(addr, NonceKey(), 0, 25)
	if err != nil {
		t.Fatalf("nonce snapshot read failed: %v", err)
	}
	nonce, ok := nonceValue.Value.Nonce()
	if !ok || nonce != 0 {
		t.Fatalf("expected recreated account nonce to reset to zero, got %d", nonce)
	}
	if nonceValue.Version != 20 {
		t.Fatalf("expected recreated account nonce default to be tied to recreate version, got %d", nonceValue.Version)
	}

	storageValue, err := blockState.Read(addr, StorageKey(slot), 0, 25)
	if err != nil {
		t.Fatalf("storage snapshot read failed: %v", err)
	}
	slotValue, ok := storageValue.Value.Storage()
	if !ok || slotValue != (common.Hash{}) {
		t.Fatalf("expected recreated account storage to reset, got %x", slotValue)
	}
	if storageValue.Version != 20 {
		t.Fatalf("expected recreated account storage default to be tied to recreate version, got %d", storageValue.Version)
	}

	balanceValue, err := blockState.Read(addr, BalanceKey(), 0, 25)
	if err != nil {
		t.Fatalf("balance snapshot read failed: %v", err)
	}
	balance, ok := balanceValue.Value.Balance()
	if !ok || !balance.IsZero() {
		t.Fatalf("expected recreated account balance to be zero after prior destruct, got %v", balance)
	}
}

func TestStateDBMVCCBlockStateDeletedAccountReadsRetainPriorNonBalanceState(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
	}
	addr := common.HexToAddress("0x1000000000000000000000000000000000000008")
	slot := common.HexToHash("0x08")
	blockState := newSeededMVCCBlockStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(9))
		statedb.SetNonce(addr, 7)
		statedb.SetCode(addr, []byte{0x60, 0x01})
		statedb.SetState(addr, slot, common.HexToHash("0xabcd"))
	}, txHashes, 1)

	ws0 := NewTxWriteSet()
	ws0.DestructAccount(addr)
	if err := blockState.ApplyWriteSet(0, 10, 0, ws0); err != nil {
		t.Fatalf("failed to apply destruct write-set: %v", err)
	}

	nonceValue, err := blockState.Read(addr, NonceKey(), 0, 20)
	if err != nil {
		t.Fatalf("nonce snapshot read failed: %v", err)
	}
	nonce, ok := nonceValue.Value.Nonce()
	if !ok || nonce != 7 {
		t.Fatalf("expected deleted account nonce to remain readable, got %d", nonce)
	}
	if nonceValue.Version != COMMITTED_VERSION {
		t.Fatalf("expected deleted account nonce to come from pre-delete state, got version %d", nonceValue.Version)
	}

	storageValue, err := blockState.Read(addr, StorageKey(slot), 0, 20)
	if err != nil {
		t.Fatalf("storage snapshot read failed: %v", err)
	}
	slotValue, ok := storageValue.Value.Storage()
	if !ok || slotValue != common.HexToHash("0xabcd") {
		t.Fatalf("expected deleted account storage to remain readable, got %x", slotValue)
	}
	if storageValue.Version != COMMITTED_VERSION {
		t.Fatalf("expected deleted account storage to come from pre-delete state, got version %d", storageValue.Version)
	}

	balanceValue, err := blockState.Read(addr, BalanceKey(), 0, 20)
	if err != nil {
		t.Fatalf("balance snapshot read failed: %v", err)
	}
	balance, ok := balanceValue.Value.Balance()
	if !ok || !balance.IsZero() {
		t.Fatalf("expected deleted account balance to read back as zero, got %v", balance)
	}
	if balanceValue.Version != 10 {
		t.Fatalf("expected deleted account balance zeroing write at version 10, got %d", balanceValue.Version)
	}
}

func TestStateDBMVCCBlockStateCreateThenDeleteStillExposesCreatedState(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x00"),
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
		common.HexToHash("0x03"),
	}
	addr := common.HexToAddress("0x1000000000000000000000000000000000000009")
	slot := common.HexToHash("0x09")
	blockState := newMVCCBlockStateForTest(t, txHashes, 1)

	ws0 := NewTxWriteSet()
	ws0.Set(addr, NonceKey(), testStateObjectValuePtr(NewNonceValue(3)))
	ws0.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xaaaa"))))
	if err := blockState.ApplyWriteSet(0, 10, 0, ws0); err != nil {
		t.Fatalf("failed to apply pre-create write-set: %v", err)
	}

	ws1 := NewTxWriteSet()
	ws1.CreateAccount(addr)
	ws1.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(11))))
	ws1.Set(addr, NonceKey(), testStateObjectValuePtr(NewNonceValue(7)))
	ws1.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xbeef"))))
	if err := blockState.ApplyWriteSet(1, 20, 0, ws1); err != nil {
		t.Fatalf("failed to apply create write-set: %v", err)
	}

	ws2 := NewTxWriteSet()
	ws2.DestructAccount(addr)
	if err := blockState.ApplyWriteSet(2, 30, 0, ws2); err != nil {
		t.Fatalf("failed to apply delete write-set: %v", err)
	}

	nonceValue, err := blockState.Read(addr, NonceKey(), 0, 40)
	if err != nil {
		t.Fatalf("nonce snapshot read failed: %v", err)
	}
	nonce, ok := nonceValue.Value.Nonce()
	if !ok || nonce != 7 {
		t.Fatalf("expected deleted account to expose nonce from create epoch, got %d", nonce)
	}
	if nonceValue.Version != 20 {
		t.Fatalf("expected nonce version 20, got %d", nonceValue.Version)
	}

	storageValue, err := blockState.Read(addr, StorageKey(slot), 0, 40)
	if err != nil {
		t.Fatalf("storage snapshot read failed: %v", err)
	}
	slotValue, ok := storageValue.Value.Storage()
	if !ok || slotValue != common.HexToHash("0xbeef") {
		t.Fatalf("expected deleted account to expose storage from create epoch, got %x", slotValue)
	}
	if storageValue.Version != 20 {
		t.Fatalf("expected storage version 20, got %d", storageValue.Version)
	}

	balanceValue, err := blockState.Read(addr, BalanceKey(), 0, 40)
	if err != nil {
		t.Fatalf("balance snapshot read failed: %v", err)
	}
	balance, ok := balanceValue.Value.Balance()
	if !ok || !balance.IsZero() {
		t.Fatalf("expected deleted account balance to be zero, got %v", balance)
	}
	if balanceValue.Version != 30 {
		t.Fatalf("expected balance zeroing write at delete version 30, got %d", balanceValue.Version)
	}
}

func TestStateDBMVCCBlockStateCreateWithoutFieldWritesStillFencesPreCreateState(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x10"),
		common.HexToHash("0x11"),
		common.HexToHash("0x12"),
	}
	addr := common.HexToAddress("0x1000000000000000000000000000000000000010")
	slot := common.HexToHash("0x10")
	blockState := newMVCCBlockStateForTest(t, txHashes, 1)

	ws0 := NewTxWriteSet()
	ws0.Set(addr, NonceKey(), testStateObjectValuePtr(NewNonceValue(3)))
	ws0.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0xaaaa"))))
	if err := blockState.ApplyWriteSet(0, 10, 0, ws0); err != nil {
		t.Fatalf("failed to apply pre-create write-set: %v", err)
	}

	ws1 := NewTxWriteSet()
	ws1.CreateAccount(addr)
	if err := blockState.ApplyWriteSet(1, 20, 0, ws1); err != nil {
		t.Fatalf("failed to apply create-only write-set: %v", err)
	}

	ws2 := NewTxWriteSet()
	ws2.DestructAccount(addr)
	if err := blockState.ApplyWriteSet(2, 30, 0, ws2); err != nil {
		t.Fatalf("failed to apply delete write-set: %v", err)
	}

	nonceValue, err := blockState.Read(addr, NonceKey(), 0, 40)
	if err != nil {
		t.Fatalf("nonce snapshot read failed: %v", err)
	}
	nonce, ok := nonceValue.Value.Nonce()
	if !ok || nonce != 0 {
		t.Fatalf("expected created-then-deleted account nonce default 0, got %d", nonce)
	}
	if nonceValue.Version != 20 {
		t.Fatalf("expected nonce default to be tied to create version 20, got %d", nonceValue.Version)
	}

	storageValue, err := blockState.Read(addr, StorageKey(slot), 0, 40)
	if err != nil {
		t.Fatalf("storage snapshot read failed: %v", err)
	}
	slotValue, ok := storageValue.Value.Storage()
	if !ok || slotValue != (common.Hash{}) {
		t.Fatalf("expected created-then-deleted account storage default zero, got %x", slotValue)
	}
	if storageValue.Version != 20 {
		t.Fatalf("expected storage default to be tied to create version 20, got %d", storageValue.Version)
	}

	balanceValue, err := blockState.Read(addr, BalanceKey(), 0, 40)
	if err != nil {
		t.Fatalf("balance snapshot read failed: %v", err)
	}
	balance, ok := balanceValue.Value.Balance()
	if !ok || !balance.IsZero() {
		t.Fatalf("expected deleted account balance to be zero, got %v", balance)
	}
	if balanceValue.Version != 30 {
		t.Fatalf("expected balance zeroing write at delete version 30, got %d", balanceValue.Version)
	}
}

func TestStateDBMVCCBlockStateWriteBackMaterializesLatestVisibleState(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
	}
	blockState := newMVCCBlockStateForTest(t, txHashes, 1)
	addr := common.HexToAddress("0x1000000000000000000000000000000000000006")
	slot := common.HexToHash("0x06")

	ws0 := NewTxWriteSet()
	ws0.CreateAccount(addr)
	ws0.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(3))))
	ws0.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x1111"))))
	if err := blockState.ApplyWriteSet(0, 10, 0, ws0); err != nil {
		t.Fatalf("failed to apply first write-set: %v", err)
	}

	ws1 := NewTxWriteSet()
	ws1.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(8))))
	ws1.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x2222"))))
	if err := blockState.ApplyWriteSet(1, 20, 0, ws1); err != nil {
		t.Fatalf("failed to apply second write-set: %v", err)
	}

	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}

	if !blockState.statedb.Exist(addr) {
		t.Fatal("expected account to exist after writeback")
	}
	if got := blockState.statedb.GetBalance(addr); got.Cmp(uint256.NewInt(8)) != 0 {
		t.Fatalf("unexpected final balance after writeback: %s", got)
	}
	if got := blockState.statedb.GetState(addr, slot); got != common.HexToHash("0x2222") {
		t.Fatalf("unexpected final storage after writeback: %x", got)
	}
}

func TestStateDBMVCCBlockStateConcurrentBaselineReadsPopulateSharedCache(t *testing.T) {
	txHashes := []common.Hash{common.HexToHash("0x01")}
	addr := common.HexToAddress("0x1000000000000000000000000000000000000007")
	slot := common.HexToHash("0x07")
	blockState := newSeededMVCCBlockStateForTest(t, func(statedb *state.StateDB) {
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(13))
		statedb.SetState(addr, slot, common.HexToHash("0x4444"))
	}, txHashes, 8)

	var wg sync.WaitGroup
	for workerID := 0; workerID < 8; workerID++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			if _, err := blockState.Read(addr, BalanceKey(), workerID, ERROR_VERSION); err != nil {
				t.Errorf("balance read failed: %v", err)
			}
			if _, err := blockState.Read(addr, StorageKey(slot), workerID, ERROR_VERSION); err != nil {
				t.Errorf("storage read failed: %v", err)
			}
		}(workerID)
	}
	wg.Wait()

	cache, ok := blockState.baseline.loadAccountCache(addr)
	if !ok || cache == nil || cache.Data == nil {
		t.Fatal("expected account cache entry to be populated")
	}
	storageValue, ok := blockState.baseline.loadStorageCache(addr, slot)
	if !ok || storageValue == nil || *storageValue != common.HexToHash("0x4444") {
		t.Fatalf("expected storage cache entry to be populated, got %v", storageValue)
	}
}

// TestStateDBMVCCBlockStateValidateAcceptsCreateOnlyFieldReads guards the
// Read/Validate symmetry for non-balance fields of an in-block-created account.
// Read returns INITIAL_STATE_OBJECT_VALUE tagged with createVersion when the
// field has no post-create writes (statedb_mvcc_block_state.go:403). Before
// the fix, ValidateReadSet fell through to COMMITTED_VERSION in the same
// scenario, so the recorded createVersion would not match and the validator
// would force a re-execution that the read protocol had already accepted.
func TestStateDBMVCCBlockStateValidateAcceptsCreateOnlyFieldReads(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
	}
	blockState := newMVCCBlockStateForTest(t, txHashes, 1)
	addr := common.HexToAddress("0x10000000000000000000000000000000000000a1")

	// Tx 0 creates the account in-block but leaves every non-balance field
	// untouched. Balance is also untouched here so that the lifecycle entry
	// is the only thing standing between Read and Validate.
	ws0 := NewTxWriteSet()
	ws0.CreateAccount(addr)
	const createVersion ObjectVersion = 10
	if err := blockState.ApplyWriteSet(0, createVersion, 0, ws0); err != nil {
		t.Fatalf("failed to apply create-only write-set: %v", err)
	}

	// Tx 1 reads every non-balance field plus existence at snapshot=20. Each
	// non-balance read should be tagged with createVersion (10) per the Read
	// contract; existence carries the same version because the lifecycle entry
	// is the only existence write before snapshot.
	const snapshot ObjectVersion = 20
	readSet := NewTxReadSet()
	existsValue, err := blockState.Exists(addr, 0, snapshot)
	if err != nil {
		t.Fatalf("exists read failed: %v", err)
	}
	if existsValue.Version != createVersion {
		t.Fatalf("expected exists read to carry createVersion %d, got %d", createVersion, existsValue.Version)
	}
	existsCache := readSet.GetExistsVersionCache(addr)
	*existsCache = existsValue

	keys := []AccountFieldKey{
		NonceKey(),
		CodeHashKey(),
		CodeKey(),
		ExtraKey(),
		StorageKey(common.HexToHash("0x01")),
	}
	for _, key := range keys {
		value, err := blockState.Read(addr, key, 0, snapshot)
		if err != nil {
			t.Fatalf("read key=%v failed: %v", key, err)
		}
		if value.Version != createVersion {
			t.Fatalf("expected key=%v to carry createVersion %d, got %d", key, createVersion, value.Version)
		}
		cache := readSet.GetObjectVersionCache(addr, key)
		*cache = value
	}

	// With Read tagging each field at createVersion, ValidateReadSet must
	// agree even though the per-field object histories are empty.
	if !blockState.ValidateReadSet(readSet, snapshot, 0) {
		t.Fatal("expected validation to accept create-only field reads")
	}
}

// TestStateDBMVCCBlockStateValidateAcceptsBalanceWrittenBeforeRecreate guards
// the Read/Validate symmetry for balance across an in-block re-create. Balance
// survives CreateAccount, so Read resolves it with no create cutoff and returns
// the pre-create write. Validation used to cut the balance history off at the
// create version, saw no entry, expected COMMITTED_VERSION, and forced a
// spurious re-execution. Mainnet block 67002259 hit this: tx 2117 created an
// account and set its balance, tx 3167 re-created it without touching balance,
// and every later balance read of it failed validation.
func TestStateDBMVCCBlockStateValidateAcceptsBalanceWrittenBeforeRecreate(t *testing.T) {
	txHashes := []common.Hash{
		common.HexToHash("0x01"),
		common.HexToHash("0x02"),
		common.HexToHash("0x03"),
	}
	blockState := newMVCCBlockStateForTest(t, txHashes, 1)
	addr := common.HexToAddress("0x10000000000000000000000000000000000000a2")

	const balanceVersion ObjectVersion = 10
	ws0 := NewTxWriteSet()
	ws0.CreateAccount(addr)
	ws0.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(7))))
	if err := blockState.ApplyWriteSet(0, balanceVersion, 0, ws0); err != nil {
		t.Fatalf("failed to apply create+balance write-set: %v", err)
	}

	ws1 := NewTxWriteSet()
	ws1.CreateAccount(addr)
	if err := blockState.ApplyWriteSet(1, 20, 0, ws1); err != nil {
		t.Fatalf("failed to apply re-create write-set: %v", err)
	}

	const snapshot ObjectVersion = 30
	value, err := blockState.Read(addr, BalanceKey(), 0, snapshot)
	if err != nil {
		t.Fatalf("balance read failed: %v", err)
	}
	if balance, ok := value.Value.Balance(); !ok || balance.Cmp(uint256.NewInt(7)) != 0 {
		t.Fatalf("expected balance 7 to survive re-create, got %v", balance)
	}
	if value.Version != balanceVersion {
		t.Fatalf("expected balance read at version %d, got %d", balanceVersion, value.Version)
	}

	readSet := NewTxReadSet()
	*readSet.GetObjectVersionCache(addr, BalanceKey()) = value
	if !blockState.ValidateReadSet(readSet, snapshot, 0) {
		t.Fatal("expected validation to accept a balance read written before a re-create")
	}
}
