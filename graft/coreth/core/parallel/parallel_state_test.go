package parallel

import (
	"fmt"
	"sync"
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/triedb"
	"github.com/holiman/uint256"
)

type testingError string

func (e testingError) Error() string { return string(e) }

func testingErrorf(format string, args ...any) error {
	return testingError(fmt.Sprintf(format, args...))
}

func testStateObjectValuePtr(v StateObjectValue) *StateObjectValue {
	return &v
}

func TestCreateExisting(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	txnHash1 := common.HexToHash("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")

	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	statedb, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	txnHashes := []common.Hash{txnHash0, txnHash1}
	blockState := NewStateDBLastWriterBlockState(statedb, txnHashes, 1, nil)

	addr := common.HexToAddress("0xcccccccccccccccccccccccccccccccccccccccc")
	balance := uint256.NewInt(1000)
	state_key := common.HexToHash("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
	state_value := common.HexToHash("0xabcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890")
	// Txn 0 creates then destructs an account, then Txn 1 creates the same account - it should inherit the balance from Txn 0's creation
	txnState0 := NewBaseTxnState(blockState, txnHash0, 0, 0, ERROR_VERSION)
	txnState0.CreateAccount(addr)
	txnState0.SetBalance(addr, balance)
	txnState0.SetState(addr, state_key, state_value)
	if err := txnState0.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit txn 0: %v", err)
	}

	txnState1 := NewBaseTxnState(blockState, txnHash1, 1, 0, ERROR_VERSION)
	txnState1.CreateAccount(addr)
	if actual := txnState1.GetBalance(addr); actual.Cmp(balance) != 0 {
		t.Fatalf("unexpected balance for recreated account: got %s, want %s", actual, balance)
	}
	if actual := txnState1.GetState(addr, state_key); actual.Cmp(common.Hash{}) != 0 {
		t.Fatalf("unexpected state value for recreated account: got %s, want %s", actual, common.Hash{})
	}
	if err := txnState1.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit txn 1: %v", err)
	}
}

func TestWriteToDestructedAccountShouldNotRecreate(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")

	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	statedb, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	txnHashes := []common.Hash{txnHash0}
	blockState := NewStateDBLastWriterBlockState(statedb, txnHashes, 1, nil)

	addr := common.HexToAddress("0xcccccccccccccccccccccccccccccccccccccccc")
	balance1 := uint256.NewInt(1000)
	balance2 := uint256.NewInt(2000)
	state_key := common.HexToHash("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
	state_value := common.HexToHash("0xabcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890")
	// Txn 0 destructs an account then writes to it - the account should not be recreated and the write should be ignored
	txnState0 := NewBaseTxnState(blockState, txnHash0, 0, 0, ERROR_VERSION)
	txnState0.CreateAccount(addr)
	txnState0.SetBalance(addr, balance1)
	txnState0.SelfDestruct(addr)
	txnState0.SetBalance(addr, balance2)
	txnState0.SetState(addr, state_key, state_value)
	if err := txnState0.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit txn 0: %v", err)
	}
	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("failed to write back block state: %v", err)
	}

	if exists := statedb.Exist(addr); exists {
		t.Fatalf("account should not exist after being destructed")
	}
	if actual := statedb.GetBalance(addr); actual.Cmp(uint256.NewInt(0)) != 0 {
		t.Fatalf("unexpected balance for destructed account: got %s, want 0", actual)
	}
}

func TestWriteBackSkipsNonBalanceWritesForDestructedAccount(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	txnHash1 := common.HexToHash("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")

	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)

	addr := common.HexToAddress("0x7777777777777777777777777777777777777777")
	slot := common.HexToHash("0x1234")
	slotValue := common.HexToHash("0xbeef")
	code := []byte{0x60, 0x01, 0x60, 0x00, 0x55}

	seed.CreateAccount(addr)
	seed.SetBalance(addr, uint256.NewInt(1))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}
	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)

	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0, txnHash1}, 1, nil)

	tx0 := NewBaseTxnState(blockState, txnHash0, 0, 0, ERROR_VERSION)
	tx0.SetCode(addr, code)
	tx0.SetState(addr, slot, slotValue)
	tx0.SetNonce(addr, 9)
	if err := tx0.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit tx0: %v", err)
	}

	tx1 := NewBaseTxnState(blockState, txnHash1, 1, 0, ERROR_VERSION)
	tx1.SelfDestruct(addr)
	if err := tx1.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit tx1: %v", err)
	}

	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("failed to write back block state: %v", err)
	}

	if statedb.Exist(addr) {
		t.Fatalf("account should not exist after selfdestruct writeback")
	}
	if got := statedb.GetCode(addr); len(got) != 0 {
		t.Fatalf("destructed account should not retain code, got %x", got)
	}
	if got := statedb.GetNonce(addr); got != 0 {
		t.Fatalf("destructed account should not retain nonce, got %d", got)
	}
	if got := statedb.GetState(addr, slot); got != (common.Hash{}) {
		t.Fatalf("destructed account should not retain storage, got %s", got)
	}
}

func TestRecreatedAccountReadsDoNotLeakBaselineState(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	txnHash1 := common.HexToHash("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	txnHash2 := common.HexToHash("0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc")

	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)

	addr := common.HexToAddress("0xcccccccccccccccccccccccccccccccccccccccc")
	slot := common.HexToHash("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
	slotValue := common.HexToHash("0xabcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890")
	code := []byte{0x60, 0x01, 0x60, 0x00, 0x55}

	seed.CreateAccount(addr)
	seed.SetBalance(addr, uint256.NewInt(99))
	seed.SetNonce(addr, 7)
	seed.SetCode(addr, code)
	seed.SetState(addr, slot, slotValue)
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}
	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)

	txnHashes := []common.Hash{txnHash0, txnHash1, txnHash2}
	blockState := NewStateDBLastWriterBlockState(statedb, txnHashes, 1, nil)

	tx0 := NewBaseTxnState(blockState, txnHash0, 0, 0, ERROR_VERSION)
	tx0.SelfDestruct(addr)
	if err := tx0.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit tx0: %v", err)
	}

	tx1 := NewBaseTxnState(blockState, txnHash1, 1, 0, ERROR_VERSION)
	tx1.CreateAccount(addr)
	tx1.SetBalance(addr, uint256.NewInt(5))
	if err := tx1.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit tx1: %v", err)
	}

	tx2 := NewBaseTxnState(blockState, txnHash2, 2, 0, ERROR_VERSION)
	if got := tx2.GetNonce(addr); got != 0 {
		t.Fatalf("unexpected nonce leaked from baseline: got %d want 0", got)
	}
	if got := tx2.GetState(addr, slot); got != (common.Hash{}) {
		t.Fatalf("unexpected storage leaked from baseline: got %s want %s", got, common.Hash{})
	}
	if got := tx2.GetCode(addr); len(got) != 0 {
		t.Fatalf("unexpected code leaked from baseline: got %x want empty", got)
	}
	if got := tx2.GetCodeHash(addr); got != types.EmptyCodeHash {
		t.Fatalf("unexpected code hash leaked from baseline: got %s want %s", got, types.EmptyCodeHash)
	}
	if got := tx2.GetBalance(addr); got.Cmp(uint256.NewInt(5)) != 0 {
		t.Fatalf("unexpected recreated account balance: got %s want 5", got)
	}
}

func TestValidateReadSetDetectsSpeculativeCreatedAccountReads(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	txnHash1 := common.HexToHash("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")

	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	statedb, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0, txnHash1}, 2, nil)

	addr := common.HexToAddress("0x9999999999999999999999999999999999999999")
	code := []byte{0x60, 0x01, 0x60, 0x00, 0x55}

	// Simulate speculative execution of tx1 against an address that does not yet exist.
	tx1 := NewBaseTxnState(blockState, txnHash1, 1, 1, ERROR_VERSION)
	tx1.CreateAccount(addr)
	if got := tx1.GetCodeHash(addr); got != types.EmptyCodeHash {
		t.Fatalf("unexpected speculative code hash: got %s want %s", got, types.EmptyCodeHash)
	}

	// Canonical tx0 then creates and populates the same address before tx1 validates.
	tx0 := NewBaseTxnState(blockState, txnHash0, 0, 0, ERROR_VERSION)
	tx0.CreateAccount(addr)
	tx0.SetCode(addr, code)
	if err := tx0.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit tx0: %v", err)
	}

	if !blockState.ValidateReadSet(tx1.ReadSet(), ERROR_VERSION, 0) {
		t.Fatalf("expected speculative created-account read-set validation to succeed since read-after-create will not query block state")
	}
}

func TestValidateReadSetMatchesCurrentVersions(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	statedb, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)

	addr := common.HexToAddress("0xcccccccccccccccccccccccccccccccccccccccc")
	slot := common.HexToHash("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
	key := StorageKey(slot)

	readSet := NewTxReadSet()
	versionedExists, err := blockState.Exists(addr, 0, ERROR_VERSION)
	if err != nil {
		t.Fatalf("failed to read existence: %v", err)
	}
	if versionedExists.Exists {
		t.Fatalf("expected test account to not exist initially")
	}
	existsCache := readSet.GetExistsVersionCache(addr)
	*existsCache = versionedExists
	value, err := blockState.Read(addr, key, 0, ERROR_VERSION)
	if err != nil {
		t.Fatalf("failed to read object version: %v", err)
	}
	objectCache := readSet.GetObjectVersionCache(addr, key)
	*objectCache = value

	if !blockState.ValidateReadSet(readSet, ERROR_VERSION, 0) {
		t.Fatalf("expected read-set validation to succeed for unchanged versions")
	}
}

func TestValidateReadSetDetectsVersionMismatches(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	statedb, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)

	addr := common.HexToAddress("0xcccccccccccccccccccccccccccccccccccccccc")
	slot := common.HexToHash("0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef")
	key := StorageKey(slot)

	// Build a read-set against the initial committed versions.
	readSet := NewTxReadSet()
	versionedExists, err := blockState.Exists(addr, 0, ERROR_VERSION)
	if err != nil {
		t.Fatalf("failed to read existence: %v", err)
	}
	existsCache := readSet.GetExistsVersionCache(addr)
	*existsCache = versionedExists
	value, err := blockState.Read(addr, key, 0, ERROR_VERSION)
	if err != nil {
		t.Fatalf("failed to read object version: %v", err)
	}
	objectCache := readSet.GetObjectVersionCache(addr, key)
	*objectCache = value

	fmt.Printf("%v\n", readSet)

	// Advance canonical versions via writes.
	ws := NewTxWriteSet()
	ws.CreateAccount(addr)
	ws.Set(addr, key, testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x1"))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws); err != nil {
		t.Fatalf("failed to apply write-set: %v", err)
	}

	if blockState.ValidateReadSet(readSet, ERROR_VERSION, 0) {
		t.Fatalf("expected read-set validation to fail on version mismatch")
	}
}

func TestWriteBackPreloadAvoidsCanonicalAccountReload(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addr := common.HexToAddress("0x1111111111111111111111111111111111111111")
	seed.SetBalance(addr, uint256.NewInt(3))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)

	if _, err := blockState.Read(addr, BalanceKey(), 0, ERROR_VERSION); err != nil {
		t.Fatalf("baseline read failed: %v", err)
	}

	ws := NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceValue(uint256.NewInt(9))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws); err != nil {
		t.Fatalf("apply writeset failed: %v", err)
	}
	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if got := statedb.AccountReads; got != 0 {
		t.Fatalf("expected no canonical account reread during writeback, got %s", got)
	}
	if got := statedb.GetBalance(addr); got.Cmp(uint256.NewInt(9)) != 0 {
		t.Fatalf("unexpected balance after writeback: %s", got)
	}
}

func TestWriteBackPreloadAvoidsCanonicalStorageReload(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addr := common.HexToAddress("0x2222222222222222222222222222222222222222")
	slot := common.HexToHash("0x1")
	seed.SetBalance(addr, uint256.NewInt(1))
	seed.SetState(addr, slot, common.HexToHash("0x11"))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)

	if _, err := blockState.Read(addr, StorageKey(slot), 0, ERROR_VERSION); err != nil {
		t.Fatalf("baseline storage read failed: %v", err)
	}

	ws := NewTxWriteSet()
	ws.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x22"))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws); err != nil {
		t.Fatalf("apply writeset failed: %v", err)
	}
	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if got := statedb.AccountReads; got != 0 {
		t.Fatalf("expected no canonical account reread during storage writeback, got %s", got)
	}
	if got := statedb.StorageReads; got != 0 {
		t.Fatalf("expected no canonical storage reread during writeback, got %s", got)
	}
	if got := statedb.GetState(addr, slot); got != common.HexToHash("0x22") {
		t.Fatalf("unexpected storage value after writeback: %x", got)
	}
}

func TestConcurrentBaselineReadsShareCacheAndValidate(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addr := common.HexToAddress("0x3333333333333333333333333333333333333333")
	slot := common.HexToHash("0x5")
	seed.SetBalance(addr, uint256.NewInt(13))
	seed.SetNonce(addr, 17)
	seed.SetState(addr, slot, common.HexToHash("0x44"))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	const workers = 24
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, workers, nil)
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		workerID := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			readSet := NewTxReadSet()

			versionedExists, err := blockState.Exists(addr, workerID, ERROR_VERSION)
			if err != nil {
				errCh <- err
				return
			}
			if !versionedExists.Exists {
				errCh <- testingError("expected account to exist")
				return
			}
			existsCache := readSet.GetExistsVersionCache(addr)
			*existsCache = versionedExists

			balanceValue, err := blockState.Read(addr, BalanceKey(), workerID, ERROR_VERSION)
			if err != nil {
				errCh <- err
				return
			}
			balance, ok := balanceValue.Value.Balance()
			if !ok || balance.Cmp(uint256.NewInt(13)) != 0 {
				errCh <- testingErrorf("unexpected balance: %v", balance)
				return
			}
			cache := readSet.GetObjectVersionCache(addr, BalanceKey())
			*cache = balanceValue

			stateValue, err := blockState.Read(addr, StorageKey(slot), workerID, ERROR_VERSION)
			if err != nil {
				errCh <- err
				return
			}
			storageValue, ok := stateValue.Value.Storage()
			if !ok || storageValue != common.HexToHash("0x44") {
				errCh <- testingErrorf("unexpected storage value: %x", storageValue)
				return
			}
			objectCache := readSet.GetObjectVersionCache(addr, StorageKey(slot))
			*objectCache = stateValue

			if !blockState.ValidateReadSet(readSet, ERROR_VERSION, workerID) {
				errCh <- testingError("expected read-set validation to succeed")
				return
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if cache, ok := blockState.baseline.loadAccountCache(addr); !ok || cache == nil || cache.Data == nil {
		t.Fatal("expected shared account cache entry to be populated")
	}
	cache, ok := blockState.baseline.loadStorageCache(addr, slot)
	if !ok {
		t.Fatal("expected shared storage cache entry to be populated")
	}
	if cache == nil || *cache != common.HexToHash("0x44") {
		t.Fatalf("expected shared storage cache entry to be populated, got %v", cache)
	}
}

func TestConcurrentReadThenWriteBack(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addr := common.HexToAddress("0x4444444444444444444444444444444444444444")
	slot := common.HexToHash("0x7")
	seed.SetBalance(addr, uint256.NewInt(21))
	seed.SetState(addr, slot, common.HexToHash("0x55"))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	const readers = 16
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, readers, nil)
	var wg sync.WaitGroup
	for i := 0; i < readers; i++ {
		workerID := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := blockState.Read(addr, BalanceKey(), workerID, ERROR_VERSION); err != nil {
				t.Errorf("balance read failed: %v", err)
			}
			if _, err := blockState.Read(addr, StorageKey(slot), workerID, ERROR_VERSION); err != nil {
				t.Errorf("storage read failed: %v", err)
			}
		}()
	}
	wg.Wait()

	ws := NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceValue(uint256.NewInt(34))))
	ws.Set(addr, StorageKey(slot), testStateObjectValuePtr(NewStorageValue(common.HexToHash("0x66"))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws); err != nil {
		t.Fatalf("apply writeset failed: %v", err)
	}
	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if got := statedb.AccountReads; got != 0 {
		t.Fatalf("expected no canonical account reread, got %s", got)
	}
	if got := statedb.StorageReads; got != 0 {
		t.Fatalf("expected no canonical storage reread, got %s", got)
	}
	if got := statedb.GetBalance(addr); got.Cmp(uint256.NewInt(34)) != 0 {
		t.Fatalf("unexpected balance after writeback: %s", got)
	}
	if got := statedb.GetState(addr, slot); got != common.HexToHash("0x66") {
		t.Fatalf("unexpected storage after writeback: %x", got)
	}
}

func TestStateDBLastWriterBlockStateRejectsInvalidWorkerID(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addr := common.HexToAddress("0x5555555555555555555555555555555555555555")
	seed.SetBalance(addr, uint256.NewInt(21))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)

	if _, err := blockState.Exists(addr, -1, ERROR_VERSION); err == nil || err.Error() != "worker ID -1 out of range [0,1)" {
		t.Fatalf("expected out-of-range worker ID error, got %v", err)
	}
	if _, err := blockState.Exists(addr, 1, ERROR_VERSION); err == nil || err.Error() != "worker ID 1 out of range [0,1)" {
		t.Fatalf("expected out-of-range worker ID error, got %v", err)
	}
}

func TestStateDBLastWriterBlockStateRejectsMissingWorkerReader(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addr := common.HexToAddress("0x6666666666666666666666666666666666666666")
	seed.SetBalance(addr, uint256.NewInt(21))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 2, nil)
	blockState.baseline.nilOutReader(1)

	if _, err := blockState.Read(addr, BalanceKey(), 1, ERROR_VERSION); err == nil || err.Error() != "failed to check existence for address 0x6666666666666666666666666666666666666666: baseline reader for worker ID 1 is not initialized" {
		t.Fatalf("expected missing reader error, got %v", err)
	}
}

func TestStateDBLastWriterBlockStateMergesBalanceDeltasInOverlay(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	statedb, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)
	addr := common.HexToAddress("0x7777777777777777777777777777777777777777")

	ws0 := NewTxWriteSet()
	ws0.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(3))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws0); err != nil {
		t.Fatalf("failed to apply first delta: %v", err)
	}
	ws1 := NewTxWriteSet()
	ws1.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(4))))
	if err := blockState.ApplyWriteSet(0, 2, 0, ws1); err != nil {
		t.Fatalf("failed to apply second delta: %v", err)
	}

	entry := blockState.loadObjectState(addr, BalanceKey())
	if entry == nil {
		t.Fatal("expected canonical balance entry")
	}
	bw, ok := entry.Value.BalanceWrite()
	if !ok || bw.Kind != BalanceWriteDelta || bw.Delta.Negative || bw.Delta.Amount.Cmp(uint256.NewInt(7)) != 0 {
		t.Fatalf("unexpected canonical merged delta: %#v", bw)
	}
	if entry.Version != 2 {
		t.Fatalf("unexpected canonical version: %d", entry.Version)
	}
}

func TestStateDBLastWriterBlockStateReadResolvesDeltaToSet(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addr := common.HexToAddress("0x8888888888888888888888888888888888888888")
	seed.SetBalance(addr, uint256.NewInt(11))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)

	ws := NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(5))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws); err != nil {
		t.Fatalf("failed to apply delta write-set: %v", err)
	}

	value, err := blockState.Read(addr, BalanceKey(), 0, ERROR_VERSION)
	if err != nil {
		t.Fatalf("balance read failed: %v", err)
	}
	balance, ok := value.Value.Balance()
	if !ok || balance.Cmp(uint256.NewInt(16)) != 0 {
		t.Fatalf("unexpected resolved balance: %v", balance)
	}
	entry := blockState.loadObjectState(addr, BalanceKey())
	if entry == nil {
		t.Fatal("expected canonical balance entry after read")
	}
	if balance, ok := entry.Value.Balance(); !ok || balance.Cmp(uint256.NewInt(16)) != 0 {
		t.Fatalf("expected canonical balance entry to be normalized to set(16), got %v", balance)
	}
}

func TestStateDBLastWriterBlockStateWriteBackMaterializesBalanceDeltas(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	txnHash1 := common.HexToHash("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addrInc := common.HexToAddress("0x9999999999999999999999999999999999999999")
	addrDec := common.HexToAddress("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	seed.SetBalance(addrInc, uint256.NewInt(10))
	seed.SetBalance(addrDec, uint256.NewInt(10))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0, txnHash1}, 1, nil)

	wsInc := NewTxWriteSet()
	wsInc.Set(addrInc, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(4))))
	if err := blockState.ApplyWriteSet(0, 1, 0, wsInc); err != nil {
		t.Fatalf("failed to apply increment delta: %v", err)
	}
	wsDec := NewTxWriteSet()
	wsDec.Set(addrDec, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(true, uint256.NewInt(3))))
	if err := blockState.ApplyWriteSet(1, 2, 0, wsDec); err != nil {
		t.Fatalf("failed to apply decrement delta: %v", err)
	}

	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if got := statedb.GetBalance(addrInc); got.Cmp(uint256.NewInt(14)) != 0 {
		t.Fatalf("unexpected incremented balance after writeback: %s", got)
	}
	if got := statedb.GetBalance(addrDec); got.Cmp(uint256.NewInt(7)) != 0 {
		t.Fatalf("unexpected decremented balance after writeback: %s", got)
	}
}

func TestStateDBLastWriterBlockStateExactOpposingDeltasDropCanonicalBalanceWrite(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	txnHash1 := common.HexToHash("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	statedb, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0, txnHash1}, 1, nil)
	addr := common.HexToAddress("0xcccccccccccccccccccccccccccccccccccccccc")

	ws0 := NewTxWriteSet()
	ws0.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(5))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws0); err != nil {
		t.Fatalf("failed to apply first delta: %v", err)
	}
	if entry := blockState.loadObjectState(addr, BalanceKey()); entry == nil {
		t.Fatal("expected canonical balance entry after first delta")
	}

	ws1 := NewTxWriteSet()
	ws1.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(true, uint256.NewInt(5))))
	if err := blockState.ApplyWriteSet(1, 2, 0, ws1); err != nil {
		t.Fatalf("failed to apply second delta: %v", err)
	}

	if entry := blockState.loadObjectState(addr, BalanceKey()); entry != nil {
		t.Fatalf("expected exact opposing canonical deltas to remove the balance entry, got %#v", entry)
	}
}

func TestStateDBLastWriterBlockStateDeltaThenSetSetDominates(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	statedb, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)
	addr := common.HexToAddress("0xdddddddddddddddddddddddddddddddddddddddd")

	ws := NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(5))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws); err != nil {
		t.Fatalf("failed to apply delta: %v", err)
	}
	ws = NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(9))))
	if err := blockState.ApplyWriteSet(0, 2, 0, ws); err != nil {
		t.Fatalf("failed to apply set: %v", err)
	}

	entry := blockState.loadObjectState(addr, BalanceKey())
	if entry == nil {
		t.Fatal("expected canonical balance entry")
	}
	if balance, ok := entry.Value.Balance(); !ok || balance.Cmp(uint256.NewInt(9)) != 0 {
		t.Fatalf("expected set to dominate delta with final balance 9, got %v", balance)
	}
}

func TestStateDBLastWriterBlockStateSetThenDeltaAppliesOnTop(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	statedb, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)
	addr := common.HexToAddress("0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")

	ws := NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceSetValue(uint256.NewInt(9))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws); err != nil {
		t.Fatalf("failed to apply set: %v", err)
	}
	ws = NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(5))))
	if err := blockState.ApplyWriteSet(0, 2, 0, ws); err != nil {
		t.Fatalf("failed to apply delta: %v", err)
	}

	entry := blockState.loadObjectState(addr, BalanceKey())
	if entry == nil {
		t.Fatal("expected canonical balance entry")
	}
	if balance, ok := entry.Value.Balance(); !ok || balance.Cmp(uint256.NewInt(14)) != 0 {
		t.Fatalf("expected delta to apply on top of set with final balance 14, got %v", balance)
	}
}

func TestStateDBLastWriterBlockStateDestructedAccountWithPendingDeltaEndsAtZero(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addr := common.HexToAddress("0xffffffffffffffffffffffffffffffffffffffff")
	seed.SetBalance(addr, uint256.NewInt(10))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)

	ws := NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(5))))
	ws.DestructAccount(addr)
	if err := blockState.ApplyWriteSet(0, 1, 0, ws); err != nil {
		t.Fatalf("failed to apply destructing delta write-set: %v", err)
	}
	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if statedb.Exist(addr) {
		t.Fatal("expected account to be destructed")
	}
	if got := statedb.GetBalance(addr); !got.IsZero() {
		t.Fatalf("expected destructed account balance to be zero, got %s", got)
	}
}

func TestStateDBLastWriterBlockStateLaterDestructClearsPriorCanonicalDelta(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	txnHash1 := common.HexToHash("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addr := common.HexToAddress("0x1111222233334444555566667777888899990000")
	seed.SetBalance(addr, uint256.NewInt(10))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0, txnHash1}, 1, nil)

	ws0 := NewTxWriteSet()
	ws0.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(5))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws0); err != nil {
		t.Fatalf("failed to apply initial delta: %v", err)
	}
	entry := blockState.loadObjectState(addr, BalanceKey())
	if entry == nil {
		t.Fatal("expected canonical balance entry after delta")
	}
	bw, ok := entry.Value.BalanceWrite()
	if !ok || bw.Kind != BalanceWriteDelta || bw.Delta.Negative || bw.Delta.Amount.Cmp(uint256.NewInt(5)) != 0 {
		t.Fatalf("unexpected canonical delta entry before destruct: %#v", bw)
	}

	ws1 := NewTxWriteSet()
	ws1.DestructAccount(addr)
	if err := blockState.ApplyWriteSet(1, 2, 0, ws1); err != nil {
		t.Fatalf("failed to apply later destruct: %v", err)
	}
	entry = blockState.loadObjectState(addr, BalanceKey())
	if entry == nil {
		t.Fatal("expected canonical balance entry after destruct")
	}
	if balance, ok := entry.Value.Balance(); !ok || !balance.IsZero() {
		t.Fatalf("expected later destruct to replace prior canonical delta with zero set, got %v", balance)
	}

	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if statedb.Exist(addr) {
		t.Fatal("expected account to be destructed after writeback")
	}
	if got := statedb.GetBalance(addr); !got.IsZero() {
		t.Fatalf("expected destructed account balance to be zero, got %s", got)
	}
}

func TestStateDBLastWriterBlockStateCreatePlusDeltaWriteBackMatchesSerial(t *testing.T) {
	txnHash0 := common.HexToHash("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	statedb, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewStateDBLastWriterBlockState(statedb, []common.Hash{txnHash0}, 1, nil)
	addr := common.HexToAddress("0x1212121212121212121212121212121212121212")

	txState := NewDeltaTxnState(blockState, txnHash0, 0, 0, ERROR_VERSION)
	txState.CreateAccount(addr)
	txState.AddBalance(addr, uint256.NewInt(5))
	if err := txState.CommitTxn(ERROR_VERSION, 0); err != nil {
		t.Fatalf("failed to commit delta tx state: %v", err)
	}
	if err := blockState.WriteBack(true); err != nil {
		t.Fatalf("writeback failed: %v", err)
	}
	if !statedb.Exist(addr) {
		t.Fatal("expected created account to exist after writeback")
	}
	if got := statedb.GetBalance(addr); got.Cmp(uint256.NewInt(5)) != 0 {
		t.Fatalf("unexpected created-account balance after writeback: %s", got)
	}
}

func TestSequentialBlockStateApplyWriteSetMaterializesBalanceDeltas(t *testing.T) {
	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)

	seed, _ := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	addr := common.HexToAddress("0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	seed.SetBalance(addr, uint256.NewInt(10))
	root, err := seed.Commit(0, true)
	if err != nil {
		t.Fatalf("seed commit failed: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("triedb commit failed: %v", err)
	}

	statedb, _ := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	blockState := NewSequentialBlockState(statedb)

	ws := NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(false, uint256.NewInt(3))))
	if err := blockState.ApplyWriteSet(0, 1, 0, ws); err != nil {
		t.Fatalf("failed to apply sequential delta: %v", err)
	}
	ws = NewTxWriteSet()
	ws.Set(addr, BalanceKey(), testStateObjectValuePtr(NewBalanceDeltaValue(true, uint256.NewInt(1))))
	if err := blockState.ApplyWriteSet(0, 2, 0, ws); err != nil {
		t.Fatalf("failed to apply sequential decrement delta: %v", err)
	}

	if got := statedb.GetBalance(addr); got.Cmp(uint256.NewInt(12)) != 0 {
		t.Fatalf("unexpected sequential balance after delta materialization: %s", got)
	}
}
