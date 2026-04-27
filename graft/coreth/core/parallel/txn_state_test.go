package parallel

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/crypto"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/ava-labs/libevm/params"
	"github.com/ava-labs/libevm/triedb"
	"github.com/holiman/uint256"
)

type testBlockState struct{}

type transformTestHooks struct{}

func (transformTestHooks) TransformStateKey(_ common.Address, key common.Hash) common.Hash {
	key[0] |= 0x80
	return key
}

type recordingBlockState struct {
	lastReadAddr common.Address
	lastReadKey  AccountFieldKey
}

type balanceRecordingBlockState struct {
	readCount int
	balance   *uint256.Int
}

type changingStorageBlockState struct {
	readCount int
	addr      common.Address
	slot      common.Hash
}

func (b *recordingBlockState) Exists(common.Address, int, ObjectVersion) (*VersionedExistence, error) {
	return &VersionedExistence{Exists: true, Version: COMMITTED_VERSION}, nil
}

func (b *recordingBlockState) Read(addr common.Address, key AccountFieldKey, _ int, _ ObjectVersion) (*VersionedValue, error) {
	b.lastReadAddr = addr
	b.lastReadKey = key
	if key.Kind == StateObjectStorage {
		return &VersionedValue{Value: NewStorageValue(common.HexToHash("0x99")), Version: COMMITTED_VERSION}, nil
	}
	return (&testBlockState{}).Read(addr, key, 0, ERROR_VERSION)
}

func (b *recordingBlockState) Logs() []*types.Log { return nil }

func (b *recordingBlockState) ApplyWriteSet(int, ObjectVersion, int, *TxWriteSet) error { return nil }

func (b *recordingBlockState) AddLogs(int, int, []*types.Log) error { return nil }

func (b *recordingBlockState) AddPreimages(int, int, map[common.Hash][]byte) error { return nil }

func (b *recordingBlockState) ValidateReadSet(*TxReadSet, ObjectVersion, int) bool { return true }

func (b *recordingBlockState) WriteBack(bool) error { return nil }

func (b *recordingBlockState) Commit(uint64, bool, ...stateconf.StateDBCommitOption) (common.Hash, error) {
	return common.Hash{}, nil
}

func (b *balanceRecordingBlockState) Exists(common.Address, int, ObjectVersion) (*VersionedExistence, error) {
	return &VersionedExistence{Exists: true, Version: COMMITTED_VERSION}, nil
}

func (b *balanceRecordingBlockState) Read(addr common.Address, key AccountFieldKey, _ int, _ ObjectVersion) (*VersionedValue, error) {
	if key.Kind == StateObjectBalance {
		b.readCount++
		return &VersionedValue{Value: NewBalanceSetValue(b.balance), Version: COMMITTED_VERSION}, nil
	}
	return (&testBlockState{}).Read(addr, key, 0, ERROR_VERSION)
}

func (b *balanceRecordingBlockState) Logs() []*types.Log { return nil }

func (b *balanceRecordingBlockState) ApplyWriteSet(int, ObjectVersion, int, *TxWriteSet) error {
	return nil
}

func (b *balanceRecordingBlockState) AddLogs(int, int, []*types.Log) error { return nil }

func (b *balanceRecordingBlockState) AddPreimages(int, int, map[common.Hash][]byte) error {
	return nil
}

func (b *balanceRecordingBlockState) ValidateReadSet(*TxReadSet, ObjectVersion, int) bool {
	return true
}

func (b *balanceRecordingBlockState) WriteBack(bool) error { return nil }

func (b *balanceRecordingBlockState) Commit(uint64, bool, ...stateconf.StateDBCommitOption) (common.Hash, error) {
	return common.Hash{}, nil
}

func (b *changingStorageBlockState) Exists(common.Address, int, ObjectVersion) (*VersionedExistence, error) {
	return &VersionedExistence{Exists: true, Version: COMMITTED_VERSION}, nil
}

func (b *changingStorageBlockState) Read(addr common.Address, key AccountFieldKey, _ int, _ ObjectVersion) (*VersionedValue, error) {
	if key.Kind == StateObjectStorage && addr == b.addr && key.Slot == b.slot {
		b.readCount++
		if b.readCount == 1 {
			return &VersionedValue{Value: NewStorageValue(common.HexToHash("0x1")), Version: COMMITTED_VERSION}, nil
		}
		return &VersionedValue{Value: NewStorageValue(common.HexToHash("0x2")), Version: 1}, nil
	}
	return (&testBlockState{}).Read(addr, key, 0, ERROR_VERSION)
}

func (b *changingStorageBlockState) Logs() []*types.Log { return nil }

func (b *changingStorageBlockState) ApplyWriteSet(int, ObjectVersion, int, *TxWriteSet) error {
	return nil
}

func (b *changingStorageBlockState) AddLogs(int, int, []*types.Log) error { return nil }

func (b *changingStorageBlockState) AddPreimages(int, int, map[common.Hash][]byte) error {
	return nil
}

func (b *changingStorageBlockState) ValidateReadSet(*TxReadSet, ObjectVersion, int) bool { return true }

func (b *changingStorageBlockState) WriteBack(bool) error { return nil }

func (b *changingStorageBlockState) Commit(uint64, bool, ...stateconf.StateDBCommitOption) (common.Hash, error) {
	return common.Hash{}, nil
}

func (testBlockState) Exists(common.Address, int, ObjectVersion) (*VersionedExistence, error) {
	return &VersionedExistence{Exists: false, Version: COMMITTED_VERSION}, nil
}

func (testBlockState) Read(_ common.Address, key AccountFieldKey, _ int, _ ObjectVersion) (*VersionedValue, error) {
	switch key.Kind {
	case StateObjectBalance:
		return &VersionedValue{Value: NewBalanceValue(uint256.NewInt(0)), Version: COMMITTED_VERSION}, nil
	case StateObjectNonce:
		return &VersionedValue{Value: NewNonceValue(0), Version: COMMITTED_VERSION}, nil
	case StateObjectCodeHash:
		return &VersionedValue{Value: NewCodeHashValue(common.Hash{}), Version: COMMITTED_VERSION}, nil
	case StateObjectCode:
		return &VersionedValue{Value: NewCodeValue(nil), Version: COMMITTED_VERSION}, nil
	case StateObjectStorage:
		return &VersionedValue{Value: NewStorageValue(common.Hash{}), Version: COMMITTED_VERSION}, nil
	case StateObjectExtra:
		return &VersionedValue{Value: NewExtraValue(nil), Version: COMMITTED_VERSION}, nil
	default:
		return nil, nil
	}
}

func (testBlockState) Logs() []*types.Log { return nil }

func (testBlockState) ApplyWriteSet(int, ObjectVersion, int, *TxWriteSet) error { return nil }

func (testBlockState) AddLogs(int, int, []*types.Log) error { return nil }

func (testBlockState) AddPreimages(int, int, map[common.Hash][]byte) error { return nil }

func (testBlockState) ValidateReadSet(*TxReadSet, ObjectVersion, int) bool { return true }

func (testBlockState) WriteBack(bool) error {
	return nil
}

func (testBlockState) Commit(uint64, bool, ...stateconf.StateDBCommitOption) (common.Hash, error) {
	return common.Hash{}, nil
}

func requireWriteSetValue(t *testing.T, write *StateObjectValue, label string) *StateObjectValue {
	t.Helper()
	if write == nil {
		t.Fatalf("expected %s to be present", label)
	}
	return write
}

func TestTxnStateReadOwnWrites(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")
	slot := common.HexToHash("0x2")
	slot2 := common.HexToHash("0x3")

	tx.SetBalance(addr, uint256.NewInt(99))
	tx.SetNonce(addr, 7)
	tx.SetCode(addr, []byte{0x60, 0x00})
	tx.SetState(addr, slot, common.HexToHash("0x55"))
	tx.SetState(addr, slot2, common.HexToHash("0x66"))

	if got := tx.GetBalance(addr); got.Cmp(uint256.NewInt(99)) != 0 {
		t.Fatalf("unexpected balance: %s", got)
	}
	if got := tx.GetNonce(addr); got != 7 {
		t.Fatalf("unexpected nonce: %d", got)
	}
	if got := tx.GetState(addr, slot); got != common.HexToHash("0x55") {
		t.Fatalf("unexpected state value: %s", got)
	}
	if got := tx.GetState(addr, slot2); got != common.HexToHash("0x66") {
		t.Fatalf("unexpected state value for second slot: %s", got)
	}
	if got := tx.GetCodeSize(addr); got != 2 {
		t.Fatalf("unexpected code size: %d", got)
	}
	if accountReads, ok := tx.readSet.accounts[addr]; ok && accountReads.ObjectCount() != 0 {
		t.Fatalf("expected no base object reads when reading own writes, got %d", accountReads.ObjectCount())
	}
	if tx.writeSet.Get(addr, StorageKey(slot)) == nil {
		t.Fatalf("expected first storage slot write to be tracked in writeSet")
	}
	if tx.writeSet.Get(addr, StorageKey(slot2)) == nil {
		t.Fatalf("expected second storage slot write to be tracked in writeSet")
	}
}

func TestTxnStateLazilyAllocatesAndReusesPerTxContainers(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	if tx.preimage != nil {
		t.Fatalf("expected preimages to be allocated lazily")
	}
	if tx.accessList != nil {
		t.Fatalf("expected access list to be allocated lazily")
	}
	if tx.transient != nil {
		t.Fatalf("expected transient storage to be allocated lazily")
	}

	tx.AddPreimage(common.HexToHash("0x1"), []byte{0x1})
	if tx.preimage == nil {
		t.Fatalf("expected AddPreimage to allocate the preimage map")
	}

	rules := params.Rules{IsBerlin: true}
	sender := common.HexToAddress("0x100")
	dst := common.HexToAddress("0x200")
	precompile := common.HexToAddress("0x300")
	slot := common.HexToHash("0x400")
	tx.Prepare(rules, sender, common.Address{}, &dst, []common.Address{precompile}, types.AccessList{
		{Address: dst, StorageKeys: []common.Hash{slot}},
	})
	firstAccessList := tx.accessList
	if firstAccessList == nil {
		t.Fatalf("expected Prepare to allocate the access list")
	}
	if !firstAccessList.ContainsAddress(sender) || !firstAccessList.ContainsAddress(dst) || !firstAccessList.ContainsAddress(precompile) {
		t.Fatalf("expected Prepare to populate the warmed addresses")
	}
	if _, present := firstAccessList.Contains(dst, slot); !present {
		t.Fatalf("expected Prepare to warm the configured storage slot")
	}

	tx.SetTransientState(sender, common.HexToHash("0x1"), common.HexToHash("0x2"))
	if tx.transient == nil {
		t.Fatalf("expected SetTransientState to allocate transient storage")
	}
	firstTransientPtr := reflect.ValueOf(tx.transient).Pointer()

	tx.Prepare(rules, sender, common.Address{}, &dst, nil, nil)
	if tx.accessList != firstAccessList {
		t.Fatalf("expected Prepare to reuse the existing access list allocation")
	}
	if reflect.ValueOf(tx.transient).Pointer() != firstTransientPtr {
		t.Fatalf("expected Prepare to reuse the existing transient storage allocation")
	}
	if got := tx.GetTransientState(sender, common.HexToHash("0x1")); got != (common.Hash{}) {
		t.Fatalf("expected Prepare to clear transient storage, got %s", got)
	}
}

func TestTxnStateGetCommittedStateIgnoresVersionChange(t *testing.T) {
	addr := common.HexToAddress("0xabc")
	slot := common.HexToHash("0x2")
	base := &changingStorageBlockState{addr: addr, slot: slot}
	tx := NewBaseTxnState(base, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)

	first := tx.GetCommittedState(addr, slot)
	if first != common.HexToHash("0x1") {
		t.Fatalf("unexpected first committed state: %s", first)
	}
	// committed value have changed but txn will ignore it and return the same value read the first time
	second := tx.GetCommittedState(addr, slot)
	if second != common.HexToHash("0x1") {
		t.Fatalf("unexpected second committed state: %s", second)
	}

	recordedValue := tx.ReadSet().GetObjectVersionCache(addr, StorageKey(slot))
	if recordedValue == nil || *recordedValue == nil {
		t.Fatalf("expected read set version to be recorded")
	}
	if storageValue, ok := (*recordedValue).Value.Storage(); !ok || storageValue != common.HexToHash("0x1") {
		t.Fatalf("expected original value to remain recorded, got %s", storageValue)
	}
}

func TestTxnStateLifecycleLastOpWins(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x2"), 3, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xdef")

	tx.SelfDestruct(addr)
	tx.CreateAccount(addr)
	if tx.HasSelfDestructed(addr) {
		t.Fatalf("expected create after selfdestruct to clear selfdestruct flag")
	}
	if !tx.Exist(addr) {
		t.Fatalf("expected account to exist after create")
	}

	tx.CreateAccount(addr)
	tx.Selfdestruct6780(addr)
	if !tx.HasSelfDestructed(addr) {
		t.Fatalf("expected selfdestruct6780 after create to mark selfdestructed")
	}
	if !tx.Exist(addr) {
		t.Fatalf("expected suicided account to still be considered existing in tx overlay")
	}
}

func TestTxnStateStorageCanonicalization(t *testing.T) {
	state.TestOnlyClearRegisteredExtras()
	defer state.TestOnlyClearRegisteredExtras()
	state.RegisterExtras(transformTestHooks{})

	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")
	slot := common.HexToHash("0x2")
	value := common.HexToHash("0x55")
	transformedSlot := state.TransformStateKey(addr, slot)

	tx.SetState(addr, slot, value)

	rawSlot := requireWriteSetValue(t, tx.writeSet.Get(addr, StorageKey(slot)), "raw storage slot write")
	if rawData, ok := rawSlot.Storage(); !ok || (rawData != common.Hash{}) {
		t.Fatalf("SetState should create new account and overwrite all previous states, so the get should return a default storage value")
	}

	write := requireWriteSetValue(t, tx.writeSet.Get(addr, StorageKey(transformedSlot)), "transformed storage slot write")
	if storedValue, ok := write.Storage(); !ok || storedValue != value {
		t.Fatalf("unexpected stored value: %s", storedValue)
	}
}

func TestTxnStateStorageReadUsesCanonicalizedKey(t *testing.T) {
	state.TestOnlyClearRegisteredExtras()
	defer state.TestOnlyClearRegisteredExtras()
	state.RegisterExtras(transformTestHooks{})

	base := &recordingBlockState{}
	tx := NewBaseTxnState(base, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")
	slot := common.HexToHash("0x2")
	transformedSlot := state.TransformStateKey(addr, slot)

	got := tx.GetState(addr, slot)
	if got != common.HexToHash("0x99") {
		t.Fatalf("unexpected storage value: %s", got)
	}
	if base.lastReadAddr != addr || base.lastReadKey != StorageKey(transformedSlot) {
		t.Fatalf("expected transformed read (%v, %v), got (%v, %v)", addr, StorageKey(transformedSlot), base.lastReadAddr, base.lastReadKey)
	}
}

func TestTxnStateSnapshotIndices(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")

	if snap := tx.Snapshot(); snap != 1 {
		t.Fatalf("expected first snapshot index 1, got %d", snap)
	}

	tx.SetBalance(addr, uint256.NewInt(1))
	if snap := tx.Snapshot(); snap != 2 {
		t.Fatalf("expected second snapshot index 2, got %d", snap)
	}

	if snap := tx.Snapshot(); snap != 3 {
		t.Fatalf("expected third snapshot index 3, got %d", snap)
	}

	tx.SetNonce(addr, 2)
	if snap := tx.Snapshot(); snap != 4 {
		t.Fatalf("expected fourth snapshot index 4, got %d", snap)
	}
}

func TestTxnStateRevertToSnapshotRestoresWriteSetAndTxnLocalData(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x1111"), 7, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabcd")
	slot := common.HexToHash("0x1")
	log1 := &types.Log{Address: addr}
	log2 := &types.Log{Address: common.HexToAddress("0xbeef")}
	preimage1Key := common.HexToHash("0x11")
	preimage2Key := common.HexToHash("0x22")

	tx.SetBalance(addr, uint256.NewInt(10))
	tx.SetState(addr, slot, common.HexToHash("0xaa"))
	tx.AddRefund(9)
	tx.SetTransientState(addr, slot, common.HexToHash("0x31"))
	tx.AddAddressToAccessList(addr)
	tx.AddLog(log1)
	tx.AddPreimage(preimage1Key, []byte{0x01})
	snap := tx.Snapshot()
	if snap != 1 {
		t.Fatalf("expected snapshot id 1, got %d", snap)
	}

	tx.SetBalance(addr, uint256.NewInt(20))
	tx.SetState(addr, slot, common.HexToHash("0xbb"))
	tx.AddRefund(3)
	tx.SetTransientState(addr, slot, common.HexToHash("0x32"))
	tx.AddSlotToAccessList(addr, slot)
	tx.AddLog(log2)
	tx.AddPreimage(preimage2Key, []byte{0x02})

	tx.RevertToSnapshot(snap)

	if got := tx.GetBalance(addr); got.Cmp(uint256.NewInt(10)) != 0 {
		t.Fatalf("unexpected balance after revert: %s", got)
	}
	if got := tx.GetState(addr, slot); got != common.HexToHash("0xaa") {
		t.Fatalf("unexpected storage after revert: %s", got)
	}
	if got := tx.GetRefund(); got != 9 {
		t.Fatalf("unexpected refund after revert: %d", got)
	}
	if got := tx.GetTransientState(addr, slot); got != common.HexToHash("0x31") {
		t.Fatalf("unexpected transient value after revert: %s", got)
	}
	if present := tx.AddressInAccessList(addr); !present {
		t.Fatalf("expected address to remain in access list after revert")
	}
	if _, slotPresent := tx.SlotInAccessList(addr, slot); slotPresent {
		t.Fatalf("expected slot access-list entry to be reverted")
	}
	logs := tx.GetLogs(tx.TxHash(), 1, common.HexToHash("0x1"))
	if len(logs) != 1 {
		t.Fatalf("expected 1 log after revert, got %d", len(logs))
	}
	if len(tx.Preimages()) != 1 {
		t.Fatalf("expected 1 preimage after revert, got %d", len(tx.Preimages()))
	}
	if _, exists := tx.Preimages()[preimage2Key]; exists {
		t.Fatalf("unexpected second preimage after revert")
	}
}

func TestTxnStateRevertToSnapshotRestoresWritesRemovedByCreateAccount(t *testing.T) {
	tx := NewBaseTxnState(&recordingBlockState{}, common.HexToHash("0x5555"), 6, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xcafe")
	slot := common.HexToHash("0x9")

	tx.SetNonce(addr, 3)
	tx.SetCode(addr, []byte{0x60, 0x00})
	tx.SetState(addr, slot, common.HexToHash("0xaa"))

	snap := tx.Snapshot()

	tx.CreateAccount(addr)
	tx.SetState(addr, slot, common.HexToHash("0xbb"))

	tx.RevertToSnapshot(snap)

	if got := tx.GetNonce(addr); got != 3 {
		t.Fatalf("unexpected nonce after revert: %d", got)
	}
	if got := tx.GetCodeHash(addr); got != crypto.Keccak256Hash([]byte{0x60, 0x00}) {
		t.Fatalf("unexpected code hash after revert: %s", got)
	}
	if got := tx.GetCodeSize(addr); got != 2 {
		t.Fatalf("unexpected code size after revert: %d", got)
	}
	if got := tx.GetCode(addr); !bytes.Equal(got, []byte{0x60, 0x00}) {
		t.Fatalf("unexpected code after revert: %x", got)
	}
	if got := tx.GetState(addr, slot); got != common.HexToHash("0xaa") {
		t.Fatalf("unexpected storage after revert: %s", got)
	}
	if lifecycle, exists := tx.writeSet.Lifecycle(addr); exists && (lifecycle == lifecycleCreated || lifecycle == lifecycleCreatedAndDestructed) {
		t.Fatalf("expected create-account lifecycle change to be reverted")
	}
}

func TestTxnStateRevertToSnapshotRestoresPreviousCodeAndHash(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x7778"), 8, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xacdc")
	code1 := []byte{0x60, 0x01}
	code2 := []byte{0x60, 0x02, 0x60, 0x03}

	tx.SetCode(addr, code1)
	snap := tx.Snapshot()
	tx.SetCode(addr, code2)

	tx.RevertToSnapshot(snap)

	if got := tx.GetCodeHash(addr); got != crypto.Keccak256Hash(code1) {
		t.Fatalf("unexpected code hash after revert: %s", got)
	}
	if got := tx.GetCodeSize(addr); got != len(code1) {
		t.Fatalf("unexpected code size after revert: %d", got)
	}
	if got := tx.GetCode(addr); !bytes.Equal(got, code1) {
		t.Fatalf("unexpected code after revert: %x", got)
	}
}

func TestTxnStateRevertToSnapshotRestoresBalanceOverwrittenBySelfDestruct(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x6666"), 7, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xbead")

	tx.SetBalance(addr, uint256.NewInt(25))

	snap := tx.Snapshot()

	tx.SelfDestruct(addr)

	tx.RevertToSnapshot(snap)

	if got := tx.GetBalance(addr); got.Cmp(uint256.NewInt(25)) != 0 {
		t.Fatalf("unexpected balance after revert: %s", got)
	}
	if tx.HasSelfDestructed(addr) {
		t.Fatalf("expected selfdestruct lifecycle change to be reverted")
	}
}

func TestTxnStateUndoJournalNestedLifecycleSnapshots(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x7777"), 8, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xaaaa")
	slot1 := common.HexToHash("0x1")
	slot2 := common.HexToHash("0x2")

	tx.SetNonce(addr, 3)
	tx.SetCode(addr, []byte{0x60, 0x01})
	tx.SetState(addr, slot1, common.HexToHash("0x11"))
	tx.SetBalance(addr, uint256.NewInt(9))
	snap1 := tx.Snapshot()

	tx.CreateAccount(addr)
	tx.SetState(addr, slot2, common.HexToHash("0x22"))
	tx.AddLog(&types.Log{Address: addr})
	snap2 := tx.Snapshot()

	tx.SelfDestruct(addr)
	tx.SetBalance(addr, uint256.NewInt(4))
	tx.AddPreimage(common.HexToHash("0x44"), []byte{0x44})

	tx.RevertToSnapshot(snap2)

	if tx.HasSelfDestructed(addr) {
		t.Fatalf("expected selfdestruct change to be reverted at inner snapshot")
	}
	if got := tx.GetBalance(addr); got.Cmp(uint256.NewInt(9)) != 0 {
		t.Fatalf("unexpected balance after inner revert: %s", got)
	}
	if got := tx.GetState(addr, slot2); got != common.HexToHash("0x22") {
		t.Fatalf("unexpected slot2 after inner revert: %s", got)
	}
	if got := len(tx.GetLogs(tx.TxHash(), 1, common.HexToHash("0x1"))); got != 1 {
		t.Fatalf("expected inner log to remain after inner revert, got %d", got)
	}
	if got := len(tx.Preimages()); got != 0 {
		t.Fatalf("expected preimages added after inner snapshot to be reverted, got %d", got)
	}

	tx.RevertToSnapshot(snap1)

	if lifecycle, exists := tx.writeSet.Lifecycle(addr); !exists || (lifecycle != lifecycleCreated && lifecycle != lifecycleCreatedAndDestructed) {
		t.Fatalf("expected created lifecycle from pre-snapshot writes to remain after outer revert")
	}
	if got := tx.GetNonce(addr); got != 3 {
		t.Fatalf("unexpected nonce after outer revert: %d", got)
	}
	if got := tx.GetCodeSize(addr); got != 2 {
		t.Fatalf("unexpected code size after outer revert: %d", got)
	}
	if got := tx.GetState(addr, slot1); got != common.HexToHash("0x11") {
		t.Fatalf("unexpected slot1 after outer revert: %s", got)
	}
	if got := tx.GetState(addr, slot2); got != (common.Hash{}) {
		t.Fatalf("expected slot2 to be removed after outer revert, got %s", got)
	}
	if got := len(tx.GetLogs(tx.TxHash(), 1, common.HexToHash("0x1"))); got != 0 {
		t.Fatalf("expected logs added after outer snapshot to be reverted, got %d", got)
	}
}

func TestTxnStateUndoJournalRevertToZeroAfterMixedMutations(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x8888"), 9, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xbbbb")
	slot := common.HexToHash("0x3")

	tx.SetNonce(addr, 1)
	tx.SetCode(addr, []byte{0x60, 0x02})
	tx.SetState(addr, slot, common.HexToHash("0xaa"))
	tx.AddBalance(addr, uint256.NewInt(5))
	tx.AddAddressToAccessList(addr)
	tx.AddSlotToAccessList(addr, slot)
	tx.SetTransientState(addr, slot, common.HexToHash("0x55"))
	tx.AddLog(&types.Log{Address: addr})
	tx.AddPreimage(common.HexToHash("0x99"), []byte{0x99})
	tx.CreateAccount(addr)
	tx.SetState(addr, slot, common.HexToHash("0xbb"))
	tx.SelfDestruct(addr)

	tx.RevertToSnapshot(0)

	if lifecycle, exists := tx.writeSet.Lifecycle(addr); exists && (lifecycle == lifecycleCreated || lifecycle == lifecycleCreatedAndDestructed) {
		t.Fatalf("expected zero revert to clear lifecycle changes")
	}
	if tx.HasSelfDestructed(addr) {
		t.Fatalf("expected zero revert to clear selfdestruct changes")
	}
	if got := tx.GetNonce(addr); got != 0 {
		t.Fatalf("expected zero nonce after zero revert, got %d", got)
	}
	if got := tx.GetCodeSize(addr); got != 0 {
		t.Fatalf("expected zero code size after zero revert, got %d", got)
	}
	if got := tx.GetState(addr, slot); got != (common.Hash{}) {
		t.Fatalf("expected zero storage after zero revert, got %s", got)
	}
	if got := tx.GetBalance(addr); !got.IsZero() {
		t.Fatalf("expected zero balance after zero revert, got %s", got)
	}
	if present := tx.AddressInAccessList(addr); present {
		t.Fatalf("expected zero revert to clear access-list address")
	}
	if _, slotPresent := tx.SlotInAccessList(addr, slot); slotPresent {
		t.Fatalf("expected zero revert to clear access-list slot")
	}
	if got := tx.GetTransientState(addr, slot); got != (common.Hash{}) {
		t.Fatalf("expected zero revert to clear transient storage, got %s", got)
	}
	if got := len(tx.GetLogs(tx.TxHash(), 1, common.HexToHash("0x1"))); got != 0 {
		t.Fatalf("expected zero revert to clear logs, got %d", got)
	}
	if got := len(tx.Preimages()); got != 0 {
		t.Fatalf("expected zero revert to clear preimages, got %d", got)
	}
}

func TestTxnStateRevertToZeroSnapshotResetsTrackedState(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x2222"), 3, 0, ERROR_VERSION)
	addr := common.HexToAddress("0x1234")
	slot := common.HexToHash("0x7")

	tx.SetBalance(addr, uint256.NewInt(5))
	tx.SetState(addr, slot, common.HexToHash("0xcc"))
	tx.AddRefund(4)
	tx.SetTransientState(addr, slot, common.HexToHash("0x44"))
	tx.AddAddressToAccessList(addr)
	tx.AddLog(&types.Log{Address: addr})
	tx.AddPreimage(common.HexToHash("0x1"), []byte{0x99})

	tx.RevertToSnapshot(0)

	if got := tx.GetBalance(addr); !got.IsZero() {
		t.Fatalf("expected zero balance after revert to 0, got %s", got)
	}
	if got := tx.GetState(addr, slot); got != (common.Hash{}) {
		t.Fatalf("expected empty storage after revert to 0, got %s", got)
	}
	if got := tx.GetRefund(); got != 0 {
		t.Fatalf("expected zero refund after revert to 0, got %d", got)
	}
	if tx.refundPanic != "" {
		t.Fatalf("expected refund panic to be cleared after revert to 0, got %q", tx.refundPanic)
	}
	if got := tx.GetTransientState(addr, slot); got != (common.Hash{}) {
		t.Fatalf("expected empty transient after revert to 0, got %s", got)
	}
	if present := tx.AddressInAccessList(addr); present {
		t.Fatalf("expected access list reset after revert to 0")
	}
	if got := tx.GetLogs(tx.TxHash(), 1, common.HexToHash("0x1")); len(got) != 0 {
		t.Fatalf("expected no logs after revert to 0, got %d", len(got))
	}
	if got := tx.Preimages(); len(got) != 0 {
		t.Fatalf("expected no preimages after revert to 0, got %d", len(got))
	}
}

func TestTxnStateSnapshotRevertPreservesSnapshotLineage(t *testing.T) {
	addr1 := common.HexToAddress("0xabc")
	addr2 := common.HexToAddress("0xdef")

	txn := NewBaseTxnState(testBlockState{}, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	txn.AddAddressToAccessList(addr1)

	snapshot1 := txn.Snapshot()
	if snapshot1 != 1 {
		t.Fatalf("expected first snapshot index 1, got %d", snapshot1)
	}

	txn.AddLog(&types.Log{})
	snapshot2 := txn.Snapshot()
	if snapshot2 != 2 {
		t.Fatalf("expected second snapshot index 2, got %d", snapshot2)
	}

	txn.AddLog(&types.Log{})
	txn.AddAddressToAccessList(addr2)
	snapshot3 := txn.Snapshot()
	if snapshot3 != 3 {
		t.Fatalf("expected third snapshot index 3, got %d", snapshot3)
	}

	txn.RevertToSnapshot(snapshot2)
	if !txn.AddressInAccessList(addr1) {
		t.Fatalf("expected addr1 to remain in access list after revert")
	}
	if txn.AddressInAccessList(addr2) {
		t.Fatalf("expected addr2 to be removed from access list after revert")
	}
	if got := len(txn.GetLogs(txn.TxHash(), 1, common.HexToHash("0x1"))); got != 1 {
		t.Fatalf("expected exactly one log after revert to snapshot2, got %d", got)
	}

	snapshot4 := txn.Snapshot()
	if snapshot4 != 3 {
		t.Fatalf("expected snapshot index 3 after reverting and snapshotting again, got %d", snapshot4)
	}

	txn.AddLog(&types.Log{})
	snapshot5 := txn.Snapshot()
	if snapshot5 != 4 {
		t.Fatalf("expected snapshot index 4 after additional mutation, got %d", snapshot5)
	}

	txn.RevertToSnapshot(snapshot4)
	if !txn.AddressInAccessList(addr1) {
		t.Fatalf("expected addr1 to remain in access list after reverting to snapshot4")
	}
	if txn.AddressInAccessList(addr2) {
		t.Fatalf("expected addr2 to be absent after reverting to snapshot4")
	}
	if got := len(txn.GetLogs(txn.TxHash(), 1, common.HexToHash("0x1"))); got != 1 {
		t.Fatalf("expected exactly one log after reverting to snapshot4, got %d", got)
	}
}

func TestTxnStateSubRefundDefersPanicUntilCommit(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x3333"), 4, 0, ERROR_VERSION)

	tx.SubRefund(1)

	if tx.refundPanic == "" {
		t.Fatal("expected refund panic to be recorded")
	}

	defer func() {
		recovered := recover()
		if recovered == nil {
			t.Fatal("expected CommitTxn to panic")
		}
		msg, ok := recovered.(string)
		if !ok {
			t.Fatalf("expected string panic message, got %T", recovered)
		}
		if !strings.Contains(msg, "Refund counter below zero") {
			t.Fatalf("unexpected panic message: %q", msg)
		}
	}()

	_ = tx.CommitTxn(ERROR_VERSION, 0)
}

func TestTxnStateRevertToSnapshotClearsRecordedRefundPanic(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x4444"), 5, 0, ERROR_VERSION)

	snap := tx.Snapshot()
	tx.SubRefund(1)
	if tx.refundPanic == "" {
		t.Fatal("expected refund panic to be recorded")
	}

	tx.RevertToSnapshot(snap)

	if tx.refundPanic != "" {
		t.Fatalf("expected refund panic to be cleared after revert, got %q", tx.refundPanic)
	}
	if err := tx.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("expected commit to succeed after reverting recorded refund panic: %v", err)
	}
}

func TestTxnExistsCreatAfterDestruct(t *testing.T) {
	tx := NewBaseTxnState(testBlockState{}, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")

	tx.CreateAccount(addr)
	if !tx.Exist(addr) {
		t.Fatalf("expected account to exist after create")
	}

	tx.SetCode(addr, []byte{0x1a, 0x2b})

	tx.SelfDestruct(addr)
	if !tx.Exist(addr) {
		t.Fatalf("expected account to still exist after selfdestruct")
	}

	if tx.GetCodeSize(addr) != 2 {
		t.Fatalf("expected code size to still be 2 after selfdestruct, got %d", tx.GetCodeSize(addr))
	}
}

func TestDeltaTxnStateAddBalanceDoesNotReadBaseUntilGetBalance(t *testing.T) {
	base := &balanceRecordingBlockState{balance: uint256.NewInt(7)}
	tx := NewDeltaTxnState(base, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")

	tx.AddBalance(addr, uint256.NewInt(5))

	if base.readCount != 0 {
		t.Fatalf("expected no base balance reads during AddBalance, got %d", base.readCount)
	}
	if accountReads, ok := tx.ReadSet().accounts[addr]; ok && accountReads.ObjectCount() != 0 {
		t.Fatalf("expected no object version reads during AddBalance, got %d", accountReads.ObjectCount())
	}
	write := requireWriteSetValue(t, tx.WriteSet().Get(addr, BalanceKey()), "balance write")
	bw, ok := write.BalanceWrite()
	if !ok || bw.Kind != BalanceWriteDelta || bw.Delta.Negative || bw.Delta.Amount.Cmp(uint256.NewInt(5)) != 0 {
		t.Fatalf("unexpected balance write after AddBalance: %#v", bw)
	}

	if got := tx.GetBalance(addr); got.Cmp(uint256.NewInt(12)) != 0 {
		t.Fatalf("unexpected resolved balance: %s", got)
	}
	if base.readCount != 1 {
		t.Fatalf("expected one base balance read after GetBalance, got %d", base.readCount)
	}
	write = requireWriteSetValue(t, tx.WriteSet().Get(addr, BalanceKey()), "normalized balance write")
	if balance, ok := write.Balance(); !ok || balance.Cmp(uint256.NewInt(12)) != 0 {
		t.Fatalf("expected normalized set balance 12, got %v", balance)
	}
	if got := tx.GetBalance(addr); got.Cmp(uint256.NewInt(12)) != 0 {
		t.Fatalf("unexpected second resolved balance: %s", got)
	}
	if base.readCount != 1 {
		t.Fatalf("expected no second base balance read after normalization, got %d", base.readCount)
	}
}

func TestDeltaTxnStateMergesOpposingDeltasAndSnapshotRevert(t *testing.T) {
	base := &balanceRecordingBlockState{balance: uint256.NewInt(10)}
	tx := NewDeltaTxnState(base, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")

	tx.AddBalance(addr, uint256.NewInt(7))
	tx.SubBalance(addr, uint256.NewInt(2))

	write := requireWriteSetValue(t, tx.WriteSet().Get(addr, BalanceKey()), "merged balance delta")
	bw, ok := write.BalanceWrite()
	if !ok || bw.Kind != BalanceWriteDelta || bw.Delta.Negative || bw.Delta.Amount.Cmp(uint256.NewInt(5)) != 0 {
		t.Fatalf("unexpected merged delta: %#v", bw)
	}

	snap := tx.Snapshot()
	tx.SubBalance(addr, uint256.NewInt(9))
	write = requireWriteSetValue(t, tx.WriteSet().Get(addr, BalanceKey()), "updated balance delta")
	bw, ok = write.BalanceWrite()
	if !ok || bw.Kind != BalanceWriteDelta || !bw.Delta.Negative || bw.Delta.Amount.Cmp(uint256.NewInt(4)) != 0 {
		t.Fatalf("unexpected opposite-sign merged delta: %#v", bw)
	}

	tx.RevertToSnapshot(snap)
	write = requireWriteSetValue(t, tx.WriteSet().Get(addr, BalanceKey()), "reverted balance delta")
	bw, ok = write.BalanceWrite()
	if !ok || bw.Kind != BalanceWriteDelta || bw.Delta.Negative || bw.Delta.Amount.Cmp(uint256.NewInt(5)) != 0 {
		t.Fatalf("unexpected reverted merged delta: %#v", bw)
	}
}

func TestDeltaTxnStateDestructOverwritesDeltaWithZeroSet(t *testing.T) {
	base := &balanceRecordingBlockState{balance: uint256.NewInt(10)}
	tx := NewDeltaTxnState(base, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")

	tx.AddBalance(addr, uint256.NewInt(5))
	tx.SelfDestruct(addr)

	write := requireWriteSetValue(t, tx.WriteSet().Get(addr, BalanceKey()), "destructed balance write")
	if balance, ok := write.Balance(); !ok || !balance.IsZero() {
		t.Fatalf("expected destruct to normalize balance to zero, got %v", balance)
	}
}

func TestDeltaTxnStateDestructedAccountGetBalanceDoesNotReadBase(t *testing.T) {
	base := &balanceRecordingBlockState{balance: uint256.NewInt(99)}
	tx := NewDeltaTxnState(base, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")

	tx.SelfDestruct(addr)
	tx.AddBalance(addr, uint256.NewInt(5)) // will re-create the account with balance 5

	if got := tx.GetBalance(addr); got.Cmp(uint256.NewInt(5)) != 0 {
		t.Fatalf("unexpected destructed-account balance: %s", got)
	}
	if base.readCount != 0 {
		t.Fatalf("expected no base balance reads for tx-local destructed account, got %d", base.readCount)
	}
	if accountReads, ok := tx.ReadSet().accounts[addr]; ok {
		if accountReads.HasObject(BalanceKey()) {
			t.Fatalf("expected no base balance version recorded for tx-local destructed account")
		}
	}
	write := requireWriteSetValue(t, tx.WriteSet().Get(addr, BalanceKey()), "normalized local balance write")
	if balance, ok := write.Balance(); !ok || balance.Cmp(uint256.NewInt(5)) != 0 {
		t.Fatalf("expected normalized destructed-account set balance 5, got %v", balance)
	}
}

func TestDeltaTxnStateExactOpposingDeltasDropBalanceWrite(t *testing.T) {
	base := &balanceRecordingBlockState{balance: uint256.NewInt(10)}
	tx := NewDeltaTxnState(base, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")

	tx.AddBalance(addr, uint256.NewInt(5))
	tx.SubBalance(addr, uint256.NewInt(5))

	if tx.WriteSet().Get(addr, BalanceKey()) != nil {
		t.Fatal("expected exact opposing deltas to remove the balance write")
	}
	if accountReads, ok := tx.ReadSet().accounts[addr]; ok && accountReads.ObjectCount() != 0 {
		t.Fatalf("expected no base balance read for exact opposing deltas, got %d", accountReads.ObjectCount())
	}
	if base.readCount != 0 {
		t.Fatalf("expected no base reads for exact opposing deltas, got %d", base.readCount)
	}
}

func TestDeltaTxnStateSetBalanceAfterDeltaCollapsesToAbsoluteSet(t *testing.T) {
	base := &balanceRecordingBlockState{balance: uint256.NewInt(10)}
	tx := NewDeltaTxnState(base, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")

	tx.AddBalance(addr, uint256.NewInt(5))
	tx.SetBalance(addr, uint256.NewInt(42))

	write := requireWriteSetValue(t, tx.WriteSet().Get(addr, BalanceKey()), "absolute set balance write")
	if balance, ok := write.Balance(); !ok || balance.Cmp(uint256.NewInt(42)) != 0 {
		t.Fatalf("expected absolute set balance 42, got %v", balance)
	}
}

func TestDeltaTxnStateDeltaAfterSetUpdatesAbsoluteSetInPlace(t *testing.T) {
	base := &balanceRecordingBlockState{balance: uint256.NewInt(10)}
	tx := NewDeltaTxnState(base, common.HexToHash("0x1234"), 2, 0, ERROR_VERSION)
	addr := common.HexToAddress("0xabc")

	tx.SetBalance(addr, uint256.NewInt(40))
	tx.AddBalance(addr, uint256.NewInt(2))

	write := requireWriteSetValue(t, tx.WriteSet().Get(addr, BalanceKey()), "updated absolute set balance write")
	if balance, ok := write.Balance(); !ok || balance.Cmp(uint256.NewInt(42)) != 0 {
		t.Fatalf("expected in-place absolute set balance 42, got %v", balance)
	}
}

func TestDeltaTxnStateSequentialBlockStateMatchesDirectStateDBMutations(t *testing.T) {
	existing := common.HexToAddress("0x100")
	created := common.HexToAddress("0x200")
	slot0 := common.HexToHash("0x01")
	slot1 := common.HexToHash("0x02")
	initialCode := []byte{0x60, 0x00}
	updatedCode := []byte{0x60, 0x01, 0x55}
	logEntry := &types.Log{
		Address: existing,
		Topics:  []common.Hash{common.HexToHash("0xabc")},
		Data:    []byte{0x1, 0x2, 0x3},
	}

	newSeededState := func() *state.StateDB {
		t.Helper()
		db := rawdb.NewMemoryDatabase()
		tdb := triedb.NewDatabase(db, nil)
		statedb, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
		if err != nil {
			t.Fatalf("failed to create seeded state: %v", err)
		}
		statedb.CreateAccount(existing)
		statedb.SetBalance(existing, uint256.NewInt(100))
		statedb.SetNonce(existing, 3)
		statedb.SetCode(existing, initialCode)
		statedb.SetState(existing, slot0, common.HexToHash("0x11"), stateconf.SkipStateKeyTransformation())
		root, err := statedb.Commit(0, true)
		if err != nil {
			t.Fatalf("failed to commit seeded state: %v", err)
		}
		if err := tdb.Commit(root, false); err != nil {
			t.Fatalf("failed to persist seeded trie: %v", err)
		}
		reopened, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
		if err != nil {
			t.Fatalf("failed to reopen seeded state: %v", err)
		}
		return reopened
	}

	direct := newSeededState()
	direct.AddBalance(existing, uint256.NewInt(7))
	direct.SubBalance(existing, uint256.NewInt(2))
	direct.SetNonce(existing, 9)
	direct.SetCode(existing, updatedCode)
	direct.SetState(existing, slot0, common.HexToHash("0xaa"), stateconf.SkipStateKeyTransformation())
	direct.AddLog(&types.Log{
		Address: logEntry.Address,
		Topics:  append([]common.Hash(nil), logEntry.Topics...),
		Data:    append([]byte(nil), logEntry.Data...),
	})
	direct.CreateAccount(created)
	direct.AddBalance(created, uint256.NewInt(5))
	direct.SetNonce(created, 1)
	direct.SetState(created, slot1, common.HexToHash("0xbb"), stateconf.SkipStateKeyTransformation())

	txBacked := newSeededState()
	tx := NewDeltaTxnState(NewSequentialBlockState(txBacked), common.HexToHash("0x1234"), 2, 0, 0)
	tx.AddBalance(existing, uint256.NewInt(7))
	tx.SubBalance(existing, uint256.NewInt(2))
	tx.SetNonce(existing, 9)
	tx.SetCode(existing, updatedCode)
	tx.SetState(existing, slot0, common.HexToHash("0xaa"))
	tx.AddLog(&types.Log{
		Address: logEntry.Address,
		Topics:  append([]common.Hash(nil), logEntry.Topics...),
		Data:    append([]byte(nil), logEntry.Data...),
	})
	tx.AddBalance(created, uint256.NewInt(5))
	tx.SetNonce(created, 1)
	tx.SetState(created, slot1, common.HexToHash("0xbb"))
	if err := tx.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit txn state: %v", err)
	}

	assertSequentialStateEquivalent(t, direct, txBacked, []common.Address{existing, created}, map[common.Address][]common.Hash{
		existing: {slot0},
		created:  {slot1},
	})
	if got := len(txBacked.Logs()); got != len(direct.Logs()) {
		t.Fatalf("unexpected log count: got %d want %d", got, len(direct.Logs()))
	}
	if got, want := txBacked.Logs()[0].Address, direct.Logs()[0].Address; got != want {
		t.Fatalf("unexpected log address: got %s want %s", got, want)
	}
	if got, want := txBacked.Logs()[0].Data, direct.Logs()[0].Data; !bytes.Equal(got, want) {
		t.Fatalf("unexpected log data: got %x want %x", got, want)
	}
}

func TestDeltaTxnStateSequentialBlockStateExactOpposingDeltasAreNoOp(t *testing.T) {
	addr := common.HexToAddress("0xabc")
	slot := common.HexToHash("0x01")

	newSeededState := func() *state.StateDB {
		t.Helper()
		db := rawdb.NewMemoryDatabase()
		tdb := triedb.NewDatabase(db, nil)
		statedb, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
		if err != nil {
			t.Fatalf("failed to create seeded state: %v", err)
		}
		statedb.CreateAccount(addr)
		statedb.SetBalance(addr, uint256.NewInt(10))
		statedb.SetNonce(addr, 1)
		statedb.SetState(addr, slot, common.HexToHash("0x55"), stateconf.SkipStateKeyTransformation())
		root, err := statedb.Commit(0, true)
		if err != nil {
			t.Fatalf("failed to commit seeded state: %v", err)
		}
		if err := tdb.Commit(root, false); err != nil {
			t.Fatalf("failed to persist seeded trie: %v", err)
		}
		reopened, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
		if err != nil {
			t.Fatalf("failed to reopen seeded state: %v", err)
		}
		return reopened
	}

	direct := newSeededState()
	txBacked := newSeededState()

	tx := NewDeltaTxnState(NewSequentialBlockState(txBacked), common.HexToHash("0x2222"), 7, 0, 0)
	tx.AddBalance(addr, uint256.NewInt(5))
	tx.SubBalance(addr, uint256.NewInt(5))
	if err := tx.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit txn state: %v", err)
	}

	assertSequentialStateEquivalent(t, direct, txBacked, []common.Address{addr}, map[common.Address][]common.Hash{
		addr: {slot},
	})
}

func assertSequentialStateEquivalent(t *testing.T, want *state.StateDB, got *state.StateDB, addrs []common.Address, storage map[common.Address][]common.Hash) {
	t.Helper()
	for _, addr := range addrs {
		if got.Exist(addr) != want.Exist(addr) {
			t.Fatalf("unexpected existence for %s: got %v want %v", addr, got.Exist(addr), want.Exist(addr))
		}
		if gotBalance := got.GetBalance(addr); gotBalance.Cmp(want.GetBalance(addr)) != 0 {
			t.Fatalf("unexpected balance for %s: got %s want %s", addr, gotBalance, want.GetBalance(addr))
		}
		if gotNonce, wantNonce := got.GetNonce(addr), want.GetNonce(addr); gotNonce != wantNonce {
			t.Fatalf("unexpected nonce for %s: got %d want %d", addr, gotNonce, wantNonce)
		}
		if gotCodeHash, wantCodeHash := got.GetCodeHash(addr), want.GetCodeHash(addr); gotCodeHash != wantCodeHash {
			t.Fatalf("unexpected code hash for %s: got %s want %s", addr, gotCodeHash, wantCodeHash)
		}
		if gotCode, wantCode := got.GetCode(addr), want.GetCode(addr); !bytes.Equal(gotCode, wantCode) {
			t.Fatalf("unexpected code for %s: got %x want %x", addr, gotCode, wantCode)
		}
		for _, slot := range storage[addr] {
			if gotSlot, wantSlot := got.GetState(addr, slot, stateconf.SkipStateKeyTransformation()), want.GetState(addr, slot, stateconf.SkipStateKeyTransformation()); gotSlot != wantSlot {
				t.Fatalf("unexpected storage for %s/%s: got %s want %s", addr, slot, gotSlot, wantSlot)
			}
		}
	}
	if gotRoot, wantRoot := got.IntermediateRoot(true), want.IntermediateRoot(true); gotRoot != wantRoot {
		t.Fatalf("unexpected intermediate root: got %s want %s", gotRoot, wantRoot)
	}
}

func TestBaseTxnStateResetClearsExecutionAttemptState(t *testing.T) {
	base0 := &recordingBlockState{}
	base1 := &recordingBlockState{}
	txHash0 := common.HexToHash("0x1000")
	txHash1 := common.HexToHash("0x2000")
	addr := common.HexToAddress("0xabc")
	slot := common.HexToHash("0x1")
	snapshotVersion := ObjectVersion(17)

	tx := NewBaseTxnState(base0, txHash0, 2, 0, 11)
	tx.SetBalance(addr, uint256.NewInt(9))
	_ = tx.GetState(addr, slot)
	tx.AddRefund(5)
	tx.AddAddressToAccessList(addr)
	tx.SetTransientState(addr, slot, common.HexToHash("0xaa"))
	tx.AddLog(&types.Log{Address: addr})
	tx.AddPreimage(common.HexToHash("0x55"), []byte{0x01})
	if snap := tx.Snapshot(); snap != 1 {
		t.Fatalf("expected snapshot before reset, got %d", snap)
	}

	tx.Reset(base1, txHash1, 7, 1, snapshotVersion)

	if tx.base != base1 {
		t.Fatalf("expected reset to swap base state")
	}
	if tx.txHash != txHash1 {
		t.Fatalf("expected reset tx hash %s, got %s", txHash1, tx.txHash)
	}
	if tx.txIndex != 7 {
		t.Fatalf("expected reset tx index 7, got %d", tx.txIndex)
	}
	if tx.workerID != 1 {
		t.Fatalf("expected reset worker id 1, got %d", tx.workerID)
	}
	if tx.snapshotVersion != snapshotVersion {
		t.Fatalf("expected reset snapshot version %d, got %d", snapshotVersion, tx.snapshotVersion)
	}
	if len(tx.writeSet.accounts) != 0 {
		t.Fatalf("expected write set to be cleared on reset, got %d accounts", len(tx.writeSet.accounts))
	}
	if len(tx.readSet.accounts) != 0 {
		t.Fatalf("expected read set to be cleared on reset, got %d accounts", len(tx.readSet.accounts))
	}
	if tx.GetRefund() != 0 {
		t.Fatalf("expected refund to reset to zero, got %d", tx.GetRefund())
	}
	if tx.AddressInAccessList(addr) {
		t.Fatalf("expected access list to be cleared on reset")
	}
	if got := tx.GetTransientState(addr, slot); got != (common.Hash{}) {
		t.Fatalf("expected transient state to be cleared on reset, got %s", got)
	}
	if got := tx.GetLogs(txHash1, 1, common.HexToHash("0x1")); len(got) != 0 {
		t.Fatalf("expected logs to be cleared on reset, got %d", len(got))
	}
	if got := len(tx.Preimages()); got != 0 {
		t.Fatalf("expected preimages to be cleared on reset, got %d", got)
	}
	if len(tx.snapshots) != 0 {
		t.Fatalf("expected snapshot lineage to be cleared on reset, got %d", len(tx.snapshots))
	}
	if len(tx.journal) != 0 {
		t.Fatalf("expected undo journal to be cleared on reset, got %d entries", len(tx.journal))
	}

	got := tx.GetState(addr, slot)
	if got != common.HexToHash("0x99") {
		t.Fatalf("expected reset state to read from new base, got %s", got)
	}
	if base1.lastReadAddr != addr || base1.lastReadKey != StorageKey(slot) {
		t.Fatalf("expected post-reset reads to use new base state")
	}
}

func TestDeltaTxnStateResetClearsAttemptLocalBalanceState(t *testing.T) {
	base0 := &balanceRecordingBlockState{balance: uint256.NewInt(7)}
	base1 := &balanceRecordingBlockState{balance: uint256.NewInt(20)}
	addr := common.HexToAddress("0xabc")
	txHash1 := common.HexToHash("0x3000")

	tx := NewDeltaTxnState(base0, common.HexToHash("0x1234"), 2, 0, 11)
	tx.AddBalance(addr, uint256.NewInt(5))
	if got := tx.GetBalance(addr); got.Cmp(uint256.NewInt(12)) != 0 {
		t.Fatalf("unexpected first-attempt balance: %s", got)
	}
	if base0.readCount != 1 {
		t.Fatalf("expected one base read during first attempt, got %d", base0.readCount)
	}

	tx.Reset(base1, txHash1, 5, 1, 23)

	if tx.snapshotVersion != 23 {
		t.Fatalf("expected reset snapshot version 23, got %d", tx.snapshotVersion)
	}
	if len(tx.writeSet.accounts) != 0 {
		t.Fatalf("expected delta write set to be cleared on reset, got %d accounts", len(tx.writeSet.accounts))
	}
	if len(tx.readSet.accounts) != 0 {
		t.Fatalf("expected delta read set to be cleared on reset, got %d accounts", len(tx.readSet.accounts))
	}

	if got := tx.GetBalance(addr); got.Cmp(uint256.NewInt(20)) != 0 {
		t.Fatalf("expected reset attempt to read fresh base balance 20, got %s", got)
	}
	if base1.readCount != 1 {
		t.Fatalf("expected one fresh base read after reset, got %d", base1.readCount)
	}
	write := tx.WriteSet().Get(addr, BalanceKey())
	if write != nil {
		if balance, ok := write.Balance(); !ok || balance.Cmp(uint256.NewInt(20)) != 0 {
			t.Fatalf("expected post-reset normalized balance write 20, got %v", balance)
		}
	}
}
