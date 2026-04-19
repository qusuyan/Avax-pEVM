package blockexecutor

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	coreparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/rawdb"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/ava-labs/libevm/triedb"
	"github.com/holiman/uint256"
)

type testRuntimeBuilder struct {
	runtime *Runtime
}

func (b testRuntimeBuilder) NewLastWriterWinsRuntime() (*Runtime, error) { return b.runtime, nil }
func (b testRuntimeBuilder) NewMVCCRuntime() (*Runtime, error)           { return b.runtime, nil }

type runtimeRecorder struct {
	mu sync.Mutex

	parseCalls          map[int]int
	execCalls           map[int]int
	validateCalls       map[int]int
	validateWorkers     map[int][]int
	commitWorkers       map[int][]int
	execWorkers         map[int][]int
	execEndGas          map[int][]uint64
	executionSnapshots  map[int][]parallel.ObjectVersion
	validationSnapshots map[int][]parallel.ObjectVersion
	commitVersions      map[int][]parallel.ObjectVersion
	commitOrder         []int
	failValidateOnce    map[int]bool
	events              []string

	execHook     func(ctx context.Context, txIndex int) error
	validateHook func(txIndex int, workerID int)
}

func newRuntimeRecorder(failValidateOnce map[int]bool) *runtimeRecorder {
	return &runtimeRecorder{
		parseCalls:          make(map[int]int),
		execCalls:           make(map[int]int),
		validateCalls:       make(map[int]int),
		validateWorkers:     make(map[int][]int),
		commitWorkers:       make(map[int][]int),
		execWorkers:         make(map[int][]int),
		execEndGas:          make(map[int][]uint64),
		executionSnapshots:  make(map[int][]parallel.ObjectVersion),
		validationSnapshots: make(map[int][]parallel.ObjectVersion),
		commitVersions:      make(map[int][]parallel.ObjectVersion),
		failValidateOnce:    failValidateOnce,
	}
}

type recordingTxnState struct {
	parallel.TxnState
	recorder           *runtimeRecorder
	txIndex            int
	lastValidateWorker int
}

func (t *recordingTxnState) Reset(base parallel.BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion parallel.ObjectVersion) {
	t.txIndex = txIndex
	t.TxnState.Reset(base, txHash, txIndex, workerID, snapshotVersion)
	if base == nil {
		return
	}
	t.recorder.mu.Lock()
	t.recorder.executionSnapshots[txIndex] = append(t.recorder.executionSnapshots[txIndex], snapshotVersion)
	t.recorder.mu.Unlock()
}

func (t *recordingTxnState) ValidateTxn(snapshotVersion parallel.ObjectVersion, validateWorkerID int) (bool, error) {
	t.lastValidateWorker = validateWorkerID
	t.recorder.mu.Lock()
	t.recorder.validateCalls[t.txIndex]++
	t.recorder.validateWorkers[t.txIndex] = append(t.recorder.validateWorkers[t.txIndex], validateWorkerID)
	t.recorder.validationSnapshots[t.txIndex] = append(t.recorder.validationSnapshots[t.txIndex], snapshotVersion)
	t.recorder.events = append(t.recorder.events, fmt.Sprintf("validate:%d:w%d", t.txIndex, validateWorkerID))
	shouldFail := t.recorder.failValidateOnce[t.txIndex]
	validateHook := t.recorder.validateHook
	if shouldFail {
		delete(t.recorder.failValidateOnce, t.txIndex)
	}
	t.recorder.mu.Unlock()
	if validateHook != nil {
		validateHook(t.txIndex, validateWorkerID)
	}
	if shouldFail {
		return false, nil
	}
	return t.TxnState.ValidateTxn(snapshotVersion, validateWorkerID)
}

func (t *recordingTxnState) CommitTxn(commitVersion parallel.ObjectVersion) error {
	t.recorder.mu.Lock()
	t.recorder.commitVersions[t.txIndex] = append(t.recorder.commitVersions[t.txIndex], commitVersion)
	t.recorder.commitWorkers[t.txIndex] = append(t.recorder.commitWorkers[t.txIndex], t.lastValidateWorker)
	t.recorder.events = append(t.recorder.events, fmt.Sprintf("commit:%d", t.txIndex))
	t.recorder.mu.Unlock()
	return t.TxnState.CommitTxn(commitVersion)
}

type stubBlockState struct{}

func (stubBlockState) Exists(common.Address, int, parallel.ObjectVersion) (*parallel.VersionedExistence, error) {
	return &parallel.VersionedExistence{Exists: false, Version: parallel.COMMITTED_VERSION}, nil
}

func (stubBlockState) Read(common.Address, parallel.AccountFieldKey, int, parallel.ObjectVersion) (*parallel.VersionedValue, error) {
	return &parallel.VersionedValue{Value: parallel.INITIAL_STATE_OBJECT_VALUE, Version: parallel.COMMITTED_VERSION}, nil
}

func (stubBlockState) Logs() []*types.Log { return nil }
func (stubBlockState) ApplyWriteSet(int, parallel.ObjectVersion, *parallel.TxWriteSet) error {
	return nil
}
func (stubBlockState) AddLogs(int, []*types.Log) error                { return nil }
func (stubBlockState) AddPreimages(int, map[common.Hash][]byte) error { return nil }
func (stubBlockState) ValidateReadSet(*parallel.TxReadSet, parallel.ObjectVersion, int) bool {
	return true
}
func (stubBlockState) WriteBack(bool) error { return nil }
func (stubBlockState) Commit(uint64, bool, ...stateconf.StateDBCommitOption) (common.Hash, error) {
	return common.Hash{}, nil
}

func newTestRuntime(txCount int, recorder *runtimeRecorder) *Runtime {
	txs := make(types.Transactions, txCount)
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 21_000})
	}
	return &Runtime{
		Txs:           txs,
		BlockState:    stubBlockState{},
		BlockGasLimit: 10_000_000,
		TxnStateFactory: func(base parallel.BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion parallel.ObjectVersion) parallel.TxnState {
			return &recordingTxnState{
				TxnState: parallel.NewParallelBaseTxnState(base, txHash, txIndex, workerID, snapshotVersion),
				recorder: recorder,
				txIndex:  txIndex,
			}
		},
		NewWorkerEVM: func(workerID int, state vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
			}, vm.TxContext{}, state, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx: func(txIndex int, tx *types.Transaction) (any, error) {
			recorder.mu.Lock()
			recorder.parseCalls[txIndex]++
			recorder.mu.Unlock()
			return txIndex, nil
		},
		ExecuteTx: func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
			if parsed.(int) != txIndex {
				return nil, fmt.Errorf("parsed tx mismatch")
			}
			if recorder.execHook != nil {
				if err := recorder.execHook(ctx, txIndex); err != nil {
					return nil, err
				}
			}
			// Tests need a deterministic worker-gas signal without mutating the
			// speculative TxnState itself, so bump the EVM's cumulative gas counter directly.
			bumpTopLevelGasConsumed(evm, uint64(1000*(txIndex+1)))
			recorder.mu.Lock()
			recorder.execCalls[txIndex]++
			recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
			recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
			recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
			recorder.mu.Unlock()
			return &ExecutionResult{GasUsed: uint64(txIndex + 1)}, nil
		},
		BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			recorder.mu.Lock()
			recorder.commitOrder = append(recorder.commitOrder, txIndex)
			recorder.mu.Unlock()
			return &types.Receipt{
				TransactionIndex:  uint(txIndex),
				CumulativeGasUsed: cumulativeGasUsed,
				GasUsed:           exec.GasUsed,
				Logs:              []*types.Log{{TxIndex: uint(txIndex)}},
			}
		},
		WriteBack: func() error { return nil },
	}
}

func newSharedTestExecutorCore(runtimeCfg *Runtime, workerCount int) (*executorCore, error) {
	return newExecutorCore(runtimeCfg, workerCount, newSharedGasAdmission(runtimeCfg.BlockGasLimit))
}

func newPerWorkerTestExecutorCore(runtimeCfg *Runtime, workerCount int) (*executorCore, error) {
	return newExecutorCore(runtimeCfg, workerCount, newPerWorkerGasAdmission(workerCount, runtimeCfg.BlockGasLimit))
}

type nilRuntimeBuilder struct{}

func (nilRuntimeBuilder) NewLastWriterWinsRuntime() (*Runtime, error) { return nil, nil }
func (nilRuntimeBuilder) NewMVCCRuntime() (*Runtime, error)           { return nil, nil }

func versionGas(v parallel.ObjectVersion) uint64 {
	return uint64(v) >> deterministicVersionIndexShift
}

func versionIndex(v parallel.ObjectVersion) uint64 {
	return uint64(v) & ((uint64(1) << deterministicVersionIndexShift) - 1)
}

func bumpTopLevelGasConsumed(evm *vm.EVM, delta uint64) {
	field := reflect.ValueOf(evm).Elem().FieldByName("topLevelGasConsumed")
	ptr := (*atomic.Uint64)(unsafe.Pointer(field.UnsafeAddr()))
	ptr.Add(delta)
}

func newMVCCRuntimeForValidationConflict(t *testing.T) *Runtime {
	t.Helper()

	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("failed to create seed state db: %v", err)
	}

	addr := common.HexToAddress("0x1000000000000000000000000000000000000001")
	slot := common.HexToHash("0x01")
	seedState.CreateAccount(addr)
	seedState.SetState(addr, slot, common.HexToHash("0xaaaa"), stateconf.SkipStateKeyTransformation())

	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("failed to commit seed state: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("failed to commit seed trie db: %v", err)
	}

	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("failed to recreate state db from root: %v", err)
	}

	txs := types.Transactions{
		types.NewTx(&types.LegacyTx{Nonce: 0, Gas: 21_000}),
		types.NewTx(&types.LegacyTx{Nonce: 1, Gas: 21_000}),
	}

	return &Runtime{
		Txs:             txs,
		BlockState:      parallel.NewStateDBMVCCBlockState(statedb, []common.Hash{txs[0].Hash(), txs[1].Hash()}, 1),
		BlockGasLimit:   10_000_000,
		TxnStateFactory: parallel.NewParallelBaseTxnState,
		NewWorkerEVM: func(workerID int, state vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
			}, vm.TxContext{}, state, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx: func(txIndex int, tx *types.Transaction) (any, error) {
			return txIndex, nil
		},
		ExecuteTx: func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
			_ = ctx
			_ = workerID
			_ = evm
			_ = remainingGas
			if parsed.(int) != txIndex {
				return nil, fmt.Errorf("parsed tx mismatch")
			}
			// Both transactions read the same predecessor at snapshot 1 and then write conflicting values.
			_ = txState.GetState(addr, slot, stateconf.SkipStateKeyTransformation())
			txState.SetState(addr, slot, common.HexToHash(fmt.Sprintf("0x%x", txIndex+1)), stateconf.SkipStateKeyTransformation())
			return &ExecutionResult{GasUsed: 1}, nil
		},
		BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			return &types.Receipt{
				TransactionIndex:  uint(txIndex),
				CumulativeGasUsed: cumulativeGasUsed,
				GasUsed:           exec.GasUsed,
			}
		},
		WriteBack: func() error { return nil },
	}
}

func newMVCCRuntimeForReexecutionVisibility(t *testing.T, observed map[int][]uint64) *Runtime {
	t.Helper()

	db := rawdb.NewMemoryDatabase()
	tdb := triedb.NewDatabase(db, nil)
	seedState, err := state.New(types.EmptyRootHash, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("failed to create seed state db: %v", err)
	}

	addr := common.HexToAddress("0x2000000000000000000000000000000000000002")
	seedState.CreateAccount(addr)
	seedState.SetNonce(addr, 10)

	root, err := seedState.Commit(0, true)
	if err != nil {
		t.Fatalf("failed to commit seed state: %v", err)
	}
	if err := tdb.Commit(root, false); err != nil {
		t.Fatalf("failed to commit seed trie db: %v", err)
	}

	statedb, err := state.New(root, state.NewDatabaseWithNodeDB(db, tdb), nil)
	if err != nil {
		t.Fatalf("failed to recreate state db from root: %v", err)
	}

	txs := types.Transactions{
		types.NewTx(&types.LegacyTx{Nonce: 0, Gas: 21_000}),
		types.NewTx(&types.LegacyTx{Nonce: 1, Gas: 21_000}),
	}

	return &Runtime{
		Txs:             txs,
		BlockState:      parallel.NewStateDBMVCCBlockState(statedb, []common.Hash{txs[0].Hash(), txs[1].Hash()}, 1),
		BlockGasLimit:   10_000_000,
		TxnStateFactory: parallel.NewParallelBaseTxnState,
		NewWorkerEVM: func(workerID int, state vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{
				CanTransfer: func(vm.StateDB, common.Address, *uint256.Int) bool { return true },
				Transfer:    func(vm.StateDB, common.Address, common.Address, *uint256.Int) {},
			}, vm.TxContext{}, state, coreparams.TestChainConfig, vm.Config{}), nil
		},
		ParseTx: func(txIndex int, tx *types.Transaction) (any, error) {
			return txIndex, nil
		},
		ExecuteTx: func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
			_ = ctx
			_ = workerID
			_ = remainingGas
			if parsed.(int) != txIndex {
				return nil, fmt.Errorf("parsed tx mismatch")
			}
			value := txState.GetNonce(addr)
			observed[txIndex] = append(observed[txIndex], value)
			bumpTopLevelGasConsumed(evm, uint64(1000*(txIndex+1)))
			txState.SetNonce(addr, uint64(txIndex+1))
			return &ExecutionResult{GasUsed: 1}, nil
		},
		BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			return &types.Receipt{
				TransactionIndex:  uint(txIndex),
				CumulativeGasUsed: cumulativeGasUsed,
				GasUsed:           exec.GasUsed,
			}
		},
		WriteBack: func() error { return nil },
	}
}

func TestSequentialValidateExecutorCommitOrder(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newSequentialValidateExecutor(Config{Workers: 4}, newTestRuntime(6, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	result, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	if len(result.Receipts) != 6 {
		t.Fatalf("unexpected receipt length: got %d want 6", len(result.Receipts))
	}
	if len(recorder.commitOrder) != 6 {
		t.Fatalf("unexpected commit length: got %d want 6", len(recorder.commitOrder))
	}
	for i, got := range recorder.commitOrder {
		if got != i {
			t.Fatalf("unexpected commit order at %d: got %d want %d", i, got, i)
		}
	}
}

func TestValidateTxDetectsCommittedWriteBetweenExecutionAndValidation(t *testing.T) {
	runtimeCfg := newMVCCRuntimeForValidationConflict(t)
	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core failed: %v", err)
	}

	tx1, err := core.executeTx(context.Background(), 0, 0, 1)
	if err != nil {
		t.Fatalf("tx1 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx1)

	tx2, err := core.executeTx(context.Background(), 0, 1, 1)
	if err != nil {
		t.Fatalf("tx2 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx2)

	valid, err := core.validateTx(context.Background(), 0, tx1, 0, 11)
	if err != nil {
		t.Fatalf("tx1 validate failed: %v", err)
	}
	if !valid {
		t.Fatal("expected tx1 validation at version 11 to succeed")
	}

	if _, err := core.commitTx(0, tx1, 11); err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}

	valid, err = core.validateTx(context.Background(), 1, tx2, 0, 12)
	if err != nil {
		t.Fatalf("tx2 validate failed: %v", err)
	}
	if valid {
		t.Fatal("expected tx2 validation at version 12 to fail after tx1 committed at version 11")
	}
}

func TestValidationNeedsTaggedSnapshotAtSameGasBoundary(t *testing.T) {
	runtimeCfg := newMVCCRuntimeForValidationConflict(t)
	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core failed: %v", err)
	}

	execVersion := startVersionForWorkerGas(1)
	tx1, err := core.executeTx(context.Background(), 0, 0, execVersion)
	if err != nil {
		t.Fatalf("tx1 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx1)

	tx2, err := core.executeTx(context.Background(), 0, 1, execVersion)
	if err != nil {
		t.Fatalf("tx2 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx2)

	tx1CommitVersion := commitVersionForWorkerGas(11, 0)
	valid, err := core.validateTx(context.Background(), 0, tx1, 0, tx1CommitVersion)
	if err != nil {
		t.Fatalf("tx1 validate failed: %v", err)
	}
	if !valid {
		t.Fatal("expected tx1 validation at tagged version to succeed")
	}
	if _, err := core.commitTx(0, tx1, tx1CommitVersion); err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}

	startSnapshotAtValidation := startVersionForWorkerGas(11)
	valid, err = core.validateTx(context.Background(), 1, tx2, 0, startSnapshotAtValidation)
	if err != nil {
		t.Fatalf("tx2 start-snapshot validation failed: %v", err)
	}
	if !valid {
		t.Fatal("expected tx2 validation with (gas,0) snapshot to succeed and miss tx1's same-gas write")
	}

	taggedValidationVersion := commitVersionForWorkerGas(11, 1)
	valid, err = core.validateTx(context.Background(), 1, tx2, 0, taggedValidationVersion)
	if err != nil {
		t.Fatalf("tx2 tagged validation failed: %v", err)
	}
	if valid {
		t.Fatal("expected tx2 tagged validation to fail once tx1's same-gas commit is included")
	}
}

func TestValidateFailureReexecutionSeesCommittedPredecessor(t *testing.T) {
	observed := make(map[int][]uint64)
	runtimeCfg := newMVCCRuntimeForReexecutionVisibility(t, observed)
	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core failed: %v", err)
	}

	tx1, err := core.executeTx(context.Background(), 0, 0, parallel.ObjectVersion(1<<deterministicVersionIndexShift))
	if err != nil {
		t.Fatalf("tx1 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx1)

	tx2, err := core.executeTx(context.Background(), 0, 1, parallel.ObjectVersion(1<<deterministicVersionIndexShift))
	if err != nil {
		t.Fatalf("tx2 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx2)

	if got := observed[1]; len(got) != 1 || got[0] != 10 {
		t.Fatalf("unexpected initial tx2 read: got %v want [10]", got)
	}

	tx1Version := parallel.ObjectVersion(11<<deterministicVersionIndexShift | 1)
	valid, err := core.validateTx(context.Background(), 0, tx1, 0, tx1Version)
	if err != nil {
		t.Fatalf("tx1 validate failed: %v", err)
	}
	if !valid {
		t.Fatal("expected tx1 validation to succeed")
	}
	if _, err := core.commitTx(0, tx1, tx1Version); err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}

	tx2Version := parallel.ObjectVersion(12<<deterministicVersionIndexShift | 2)
	valid, err = core.validateTx(context.Background(), 1, tx2, 0, tx2Version)
	if err != nil {
		t.Fatalf("tx2 validate failed: %v", err)
	}
	if valid {
		t.Fatal("expected tx2 validation to fail after tx1 commit")
	}

	reexecTx2, err := core.executeTx(context.Background(), 0, 1, tx2Version)
	if err != nil {
		t.Fatalf("tx2 reexecute failed: %v", err)
	}
	defer core.releaseExecutionData(reexecTx2)

	if got := observed[1]; len(got) != 2 || got[1] != 1 {
		t.Fatalf("expected tx2 reexecution to observe tx1 write, got %v", got)
	}
}

func TestSequentialValidateExecutorDirectRerunOnValidationFailure(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{2: true})
	ex, err := newSequentialValidateExecutor(Config{Workers: 3}, newTestRuntime(5, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	result, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	if len(result.Receipts) != 5 {
		t.Fatalf("unexpected receipt length: got %d want 5", len(result.Receipts))
	}
	if recorder.execCalls[2] != 2 {
		t.Fatalf("expected tx 2 to re-execute once, got %d", recorder.execCalls[2])
	}
}

func TestSequentialValidateExecutorPropagatesExecutionError(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	recorder.execHook = func(_ context.Context, txIndex int) error {
		if txIndex == 1 {
			return fmt.Errorf("boom")
		}
		return nil
	}
	ex, err := newSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err == nil {
		t.Fatalf("expected error, got nil")
	}
}

func TestSequentialValidateExecutorPassesWorkerContextToValidate(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(4, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	for txIndex := 0; txIndex < 4; txIndex++ {
		workers := recorder.validateWorkers[txIndex]
		if len(workers) == 0 {
			t.Fatalf("expected validate worker for tx %d", txIndex)
		}
		for _, workerID := range workers {
			if workerID < 0 || workerID >= 2 {
				t.Fatalf("unexpected validate worker ID %d for tx %d", workerID, txIndex)
			}
		}
	}
}

func TestSequentialValidateExecutorParsesEachTxOnceAcrossReexecution(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{1: true})
	ex, err := newSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	for txIndex := 0; txIndex < 3; txIndex++ {
		if recorder.parseCalls[txIndex] != 1 {
			t.Fatalf("expected tx %d to parse once, got %d", txIndex, recorder.parseCalls[txIndex])
		}
	}
}

func TestSequentialValidateExecutorUsesDistinctValidationSnapshots(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	for txIndex := 0; txIndex < 3; txIndex++ {
		gotExec := recorder.executionSnapshots[txIndex]
		gotValidate := recorder.validationSnapshots[txIndex]
		gotCommit := recorder.commitVersions[txIndex]
		if len(gotExec) != 1 || len(gotValidate) != 1 || len(gotCommit) != 1 {
			t.Fatalf("unexpected version counts for tx %d: exec=%v validate=%v commit=%v", txIndex, gotExec, gotValidate, gotCommit)
		}
		if gotValidate[0] == gotExec[0] {
			t.Fatalf("tx %d validation reused execution snapshot %d", txIndex, gotValidate[0])
		}
		if gotValidate[0] != gotCommit[0] {
			t.Fatalf("tx %d validation version mismatch: got %d want %d", txIndex, gotValidate[0], gotCommit[0])
		}
	}
}

func TestSequentialExecutorCommitOrder(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newSequentialExecutor(newTestRuntime(4, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	result, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	if len(result.Receipts) != 4 {
		t.Fatalf("unexpected receipt length: got %d want 4", len(result.Receipts))
	}
	if len(recorder.validateCalls) != 0 {
		t.Fatalf("sequential executor should not validate, got %d calls", len(recorder.validateCalls))
	}
	for i, got := range recorder.commitOrder {
		if got != i {
			t.Fatalf("unexpected commit order at %d: got %d want %d", i, got, i)
		}
	}
}

func TestSequentialExecutorIgnoresValidateFailures(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{1: true})
	ex, err := newSequentialExecutor(newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}
	if recorder.execCalls[1] != 1 {
		t.Fatalf("expected tx 1 to execute once, got %d", recorder.execCalls[1])
	}
}

func TestDeterministicExecutorSamplesVersionsFromWorkerGas(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newDeterministicExecutor(Config{Workers: 1}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	wantStart := []parallel.ObjectVersion{
		startVersionForWorkerGas(0),
	}
	for txIndex := 0; txIndex < 3; txIndex++ {
		gotStart := recorder.executionSnapshots[txIndex]
		if len(gotStart) != 1 {
			t.Fatalf("unexpected start versions for tx %d: got %v", txIndex, gotStart)
		}
		gotValidate := recorder.validationSnapshots[txIndex]
		if len(gotValidate) != 1 {
			t.Fatalf("unexpected validation versions for tx %d: got %v", txIndex, gotValidate)
		}
		gotCommit := recorder.commitVersions[txIndex]
		if len(gotCommit) != 1 {
			t.Fatalf("unexpected commit versions for tx %d: got %v", txIndex, gotCommit)
		}
		if txIndex == 0 && gotStart[0] != wantStart[0] {
			t.Fatalf("unexpected first start version: got %d want %d", gotStart[0], wantStart[0])
		}
		if txIndex > 0 && versionGas(gotStart[0]) != versionGas(recorder.commitVersions[txIndex-1][0]) {
			t.Fatalf("tx %d start gas %d does not match previous commit gas %d", txIndex, versionGas(gotStart[0]), versionGas(recorder.commitVersions[txIndex-1][0]))
		}
		if want := recorder.execEndGas[txIndex][0]; versionGas(gotCommit[0]) != want {
			t.Fatalf("tx %d commit gas mismatch: got %d want %d", txIndex, versionGas(gotCommit[0]), want)
		}
		if gotValidate[0] != gotCommit[0] {
			t.Fatalf("tx %d validation version mismatch: got %d want %d", txIndex, gotValidate[0], gotCommit[0])
		}
		if gotValidate[0] == gotStart[0] {
			t.Fatalf("tx %d validation reused execution snapshot %d", txIndex, gotValidate[0])
		}
		if versionIndex(gotCommit[0]) != uint64(txIndex+1) {
			t.Fatalf("tx %d commit index mismatch: got %d want %d", txIndex, versionIndex(gotCommit[0]), txIndex+1)
		}
	}
}

func TestDeterministicExecutorRespectsMinGasGating(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newDeterministicExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	got := []int{
		recorder.execWorkers[0][0],
		recorder.execWorkers[1][0],
		recorder.execWorkers[2][0],
	}
	want := []int{0, 1, 0}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("unexpected execute worker sequence: got %v want %v", got, want)
		}
	}
}

func TestDeterministicExecutorChainsValidationOnCurrentWorker(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	tx1Executed := make(chan struct{})
	releaseTx0 := make(chan struct{})
	var once sync.Once

	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if txIndex == 0 {
			bumpTopLevelGasConsumed(evm, 3000)
			<-releaseTx0
		} else {
			bumpTopLevelGasConsumed(evm, uint64(1000*(txIndex+1)))
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		if txIndex == 1 {
			once.Do(func() { close(tx1Executed) })
		}
		return &ExecutionResult{GasUsed: uint64(txIndex + 1)}, nil
	}

	ex, err := newDeterministicExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := ex.Run(context.Background())
		done <- err
	}()

	select {
	case <-tx1Executed:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for tx1 execution")
	}
	close(releaseTx0)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("executor run failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for executor completion")
	}

	workers := recorder.validateWorkers[1]
	if len(workers) != 1 || workers[0] != 0 {
		t.Fatalf("expected tx1 validation to stay on worker 0, got %v", workers)
	}
	validatePos := -1
	for i, event := range recorder.events {
		if event == "validate:1:w0" {
			validatePos = i
			break
		}
	}
	if validatePos == -1 {
		t.Fatalf("missing tx1 validation event in %v", recorder.events)
	}
}

func TestDeterministicExecutorReexecUsesFreshSnapshot(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{1: true})
	tx1Executed := make(chan struct{})
	releaseTx0 := make(chan struct{})
	var once sync.Once

	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if txIndex == 0 {
			bumpTopLevelGasConsumed(evm, 3000)
			<-releaseTx0
		} else {
			bumpTopLevelGasConsumed(evm, uint64(1000*(txIndex+1)))
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		if txIndex == 1 {
			once.Do(func() { close(tx1Executed) })
		}
		return &ExecutionResult{GasUsed: uint64(txIndex + 1)}, nil
	}

	ex, err := newDeterministicExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := ex.Run(context.Background())
		done <- err
	}()

	select {
	case <-tx1Executed:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for tx1 execution")
	}
	close(releaseTx0)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("executor run failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for executor completion")
	}

	got := recorder.executionSnapshots[1]
	if len(got) != 2 {
		t.Fatalf("expected tx1 to have two execution snapshots, got %v", got)
	}
	if got[0] != startVersionForWorkerGas(0) {
		t.Fatalf("unexpected first snapshot for tx1: got %d want %d", got[0], startVersionForWorkerGas(0))
	}
	if want := versionGas(recorder.commitVersions[0][0]); versionGas(got[1]) != want {
		t.Fatalf("unexpected reexecution snapshot gas: got %d want %d", versionGas(got[1]), want)
	}
	if recorder.execCalls[1] != 2 {
		t.Fatalf("expected tx1 to execute twice, got %d", recorder.execCalls[1])
	}
	gotValidate := recorder.validationSnapshots[1]
	if len(gotValidate) != 1 {
		t.Fatalf("expected tx1 to have one validation snapshot before reexecution, got %v", gotValidate)
	}
	if gotValidate[0] == got[0] {
		t.Fatalf("expected first validation snapshot to differ from first execution snapshot, got %d", gotValidate[0])
	}
	if gotCommit := recorder.commitVersions[1]; len(gotCommit) != 1 || versionGas(gotCommit[0]) != recorder.execEndGas[1][1] || versionIndex(gotCommit[0]) != 2 {
		t.Fatalf("unexpected commit version for tx1: got %v", gotCommit)
	}
	if gotValidate[0] == recorder.commitVersions[1][0] {
		t.Fatalf("expected commit version to refresh after reexecution, got stale version %d", gotValidate[0])
	}
}

// TestDeterministicExecutorCommitVersionsUniqueAtSameGas verifies that when
// multiple txs commit at the same gas level (no gas consumption), each commit
// version is unique and strictly ordered by txIndex.
func TestDeterministicExecutorCommitVersionsUniqueAtSameGas(t *testing.T) {
	const txCount = 4
	recorder := newRuntimeRecorder(map[int]bool{})

	// Override ExecuteTx to NOT bump gas so all txs commit at gas=0.
	runtimeCfg := newTestRuntime(txCount, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		// No gas bump – all commits will share the same gas component.
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		return &ExecutionResult{GasUsed: 0}, nil
	}

	ex, err := newDeterministicExecutor(Config{Workers: 1}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	// All commits share gas=0, so versions are (0, txIndex+1).
	for i := 0; i < txCount; i++ {
		cv := recorder.commitVersions[i]
		if len(cv) != 1 {
			t.Fatalf("tx %d: expected 1 commit version, got %v", i, cv)
		}
		if versionGas(cv[0]) != 0 {
			t.Fatalf("tx %d: expected gas=0, got gas=%d", i, versionGas(cv[0]))
		}
		wantIndex := uint64(i + 1)
		if versionIndex(cv[0]) != wantIndex {
			t.Fatalf("tx %d: expected version index %d, got %d", i, wantIndex, versionIndex(cv[0]))
		}
		// Each commit version must be strictly larger than the previous.
		if i > 0 {
			prev := recorder.commitVersions[i-1][0]
			if parallel.ObjectVersion(cv[0]) <= parallel.ObjectVersion(prev) {
				t.Fatalf("tx %d commit version %d not greater than tx %d commit version %d", i, cv[0], i-1, prev)
			}
		}
	}
}

func TestDeterministicExecutorCommitVersionStaysMonotonicAfterEarlierValidationStarts(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	tx0ValidationStarted := make(chan struct{})
	var validateOnce sync.Once
	recorder.validateHook = func(txIndex int, workerID int) {
		if txIndex == 0 && workerID == 0 {
			validateOnce.Do(func() { close(tx0ValidationStarted) })
		}
	}

	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if parsed.(int) != txIndex {
			return nil, fmt.Errorf("parsed tx mismatch")
		}
		switch txIndex {
		case 0:
			bumpTopLevelGasConsumed(evm, 3000)
		case 1:
			bumpTopLevelGasConsumed(evm, 2000)
			<-tx0ValidationStarted
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		return &ExecutionResult{GasUsed: 1}, nil
	}

	ex, err := newDeterministicExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	tx0Version := recorder.commitVersions[0]
	tx1Version := recorder.commitVersions[1]
	if len(tx0Version) != 1 || len(tx1Version) != 1 {
		t.Fatalf("unexpected commit versions: tx0=%v tx1=%v", tx0Version, tx1Version)
	}
	if tx1Version[0] <= tx0Version[0] {
		t.Fatalf("expected later canonical commit to stay monotonic under current fix: tx0=%d tx1=%d", tx0Version[0], tx1Version[0])
	}
}

func TestDeterministicExecutorEarlyHighGasCommitDoesNotTransferLaterCommitOwnership(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	tx0ValidationStarted := make(chan struct{})
	var validateOnce sync.Once
	recorder.validateHook = func(txIndex int, workerID int) {
		if txIndex == 0 && workerID == 0 {
			validateOnce.Do(func() { close(tx0ValidationStarted) })
		}
	}

	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if parsed.(int) != txIndex {
			return nil, fmt.Errorf("parsed tx mismatch")
		}
		switch txIndex {
		case 0:
			bumpTopLevelGasConsumed(evm, 3000)
		case 1:
			bumpTopLevelGasConsumed(evm, 2000)
			<-tx0ValidationStarted
		}
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.execWorkers[txIndex] = append(recorder.execWorkers[txIndex], workerID)
		recorder.execEndGas[txIndex] = append(recorder.execEndGas[txIndex], evm.TopLevelGasConsumed())
		recorder.events = append(recorder.events, fmt.Sprintf("exec:%d:w%d", txIndex, workerID))
		recorder.mu.Unlock()
		return &ExecutionResult{GasUsed: 1}, nil
	}
	ex, err := newDeterministicExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	if _, err := ex.Run(context.Background()); err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	if got := recorder.commitWorkers[0]; len(got) != 1 || got[0] != 0 {
		t.Fatalf("expected tx0 to commit on worker 0, got %v", got)
	}
	if got := recorder.commitWorkers[1]; len(got) != 1 || got[0] != 0 {
		t.Fatalf("expected tx1 commit ownership to stay with worker 0 after tx0 commits first, got %v", got)
	}
}

func TestDeterministicExecutorSampleStartVersionUsesStrictWorkerGasCutoff(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(1, recorder)
	core, err := newSharedTestExecutorCore(runtimeCfg, 1)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}
	bumpTopLevelGasConsumed(core.evmByWorker[0], 100)

	workerGas, err := core.workerGasConsumed(0)
	if err != nil {
		t.Fatalf("workerGasConsumed: %v", err)
	}
	sv := startVersionForWorkerGas(workerGas)
	got := versionGas(sv)
	if got != 100 {
		t.Fatalf("startVersion gas: got %d, want 100", got)
	}
	if versionIndex(sv) != 0 {
		t.Fatalf("startVersion index: got %d, want 0", versionIndex(sv))
	}

	bumpTopLevelGasConsumed(core.evmByWorker[0], 6000) // total = 6100
	workerGas, err = core.workerGasConsumed(0)
	if err != nil {
		t.Fatalf("workerGasConsumed: %v", err)
	}
	sv = startVersionForWorkerGas(workerGas)
	got = versionGas(sv)
	if got != 6100 {
		t.Fatalf("startVersion gas: got %d, want 6100", got)
	}
}

func TestDeterministicExecutorIgnoresDoneWorkersForScheduling(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(1, recorder)
	core, err := newSharedTestExecutorCore(runtimeCfg, 2)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}
	ex := &DeterministicExecutor{
		core:        core,
		txExecState: make([]slotState, 1),
		txExecData:  make([]slotData, 1),
	}
	workerDone := make([]atomic.Bool, 2)

	bumpTopLevelGasConsumed(core.evmByWorker[0], 100)
	bumpTopLevelGasConsumed(core.evmByWorker[1], 200)

	canSchedule, err := ex.workerCanSchedule(1, workerDone)
	if err != nil {
		t.Fatalf("workerCanSchedule: %v", err)
	}
	if canSchedule {
		t.Fatal("expected worker 1 to be blocked by lower-gas active worker 0")
	}

	workerDone[0].Store(true)
	canSchedule, err = ex.workerCanSchedule(1, workerDone)
	if err != nil {
		t.Fatalf("workerCanSchedule after done: %v", err)
	}
	if !canSchedule {
		t.Fatal("expected worker 1 to ignore done worker 0 and become schedulable")
	}
}

func TestSharedGasAdmissionSharesRemainingGasAcrossWorkers(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.BlockGasLimit = 10
	runtimeCfg.Txs[0] = types.NewTx(&types.LegacyTx{Nonce: 0, Gas: 1})
	runtimeCfg.Txs[1] = types.NewTx(&types.LegacyTx{Nonce: 1, Gas: 2})

	core, err := newSharedTestExecutorCore(runtimeCfg, 2)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}

	tx0, err := core.executeTx(WithWorkerID(context.Background(), 0), 0, 0, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("tx0 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx0)

	tx1, err := core.executeTx(WithWorkerID(context.Background(), 1), 1, 1, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("tx1 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx1)

	if got := tx0.exec.GasUsed; got != 1 {
		t.Fatalf("unexpected tx0 gas used: got %d want 1", got)
	}
	if got := tx1.exec.GasUsed; got != 2 {
		t.Fatalf("unexpected tx1 gas used: got %d want 2", got)
	}

	if _, err := core.commitTx(0, tx0, 1); err != nil {
		t.Fatalf("tx0 commit failed: %v", err)
	}
	remaining0, err := core.remainingGas(0)
	if err != nil {
		t.Fatalf("worker 0 remaining gas: %v", err)
	}
	remaining1, err := core.remainingGas(1)
	if err != nil {
		t.Fatalf("worker 1 remaining gas: %v", err)
	}
	if remaining0 != 9 || remaining1 != 9 {
		t.Fatalf("shared gas should match across workers, got worker0=%d worker1=%d want 9", remaining0, remaining1)
	}

	if _, err := core.commitTx(1, tx1, 2); err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}
	remaining0, err = core.remainingGas(0)
	if err != nil {
		t.Fatalf("worker 0 remaining gas after tx1: %v", err)
	}
	remaining1, err = core.remainingGas(1)
	if err != nil {
		t.Fatalf("worker 1 remaining gas after tx1: %v", err)
	}
	if remaining0 != 7 || remaining1 != 7 {
		t.Fatalf("shared gas should stay in sync after both commits, got worker0=%d worker1=%d want 7", remaining0, remaining1)
	}
}

func TestPerWorkerGasAdmissionIsolatesWorkers(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.BlockGasLimit = 10
	runtimeCfg.Txs[0] = types.NewTx(&types.LegacyTx{Nonce: 0, Gas: 1})
	runtimeCfg.Txs[1] = types.NewTx(&types.LegacyTx{Nonce: 1, Gas: 2})

	core, err := newPerWorkerTestExecutorCore(runtimeCfg, 2)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}

	tx0, err := core.executeTx(WithWorkerID(context.Background(), 0), 0, 0, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("tx0 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx0)

	tx1, err := core.executeTx(WithWorkerID(context.Background(), 1), 1, 1, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("tx1 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx1)

	if _, err := core.commitTx(0, tx0, 1); err != nil {
		t.Fatalf("tx0 commit failed: %v", err)
	}

	remaining0, err := core.remainingGas(0)
	if err != nil {
		t.Fatalf("worker 0 remaining gas: %v", err)
	}
	remaining1, err := core.remainingGas(1)
	if err != nil {
		t.Fatalf("worker 1 remaining gas: %v", err)
	}
	if remaining0 != 9 {
		t.Fatalf("unexpected worker 0 remaining gas: got %d want 9", remaining0)
	}
	if remaining1 != 10 {
		t.Fatalf("worker 1 should be unchanged by worker 0 commit: got %d want 10", remaining1)
	}

	if _, err := core.commitTx(1, tx1, 2); err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}
	remaining0, err = core.remainingGas(0)
	if err != nil {
		t.Fatalf("worker 0 remaining gas after tx1: %v", err)
	}
	remaining1, err = core.remainingGas(1)
	if err != nil {
		t.Fatalf("worker 1 remaining gas after tx1: %v", err)
	}
	if remaining0 != 9 || remaining1 != 8 {
		t.Fatalf("per-worker gas should stay isolated, got worker0=%d worker1=%d want 9/8", remaining0, remaining1)
	}
}

func TestPerWorkerGasAdmissionExecuteUsesWorkerSpecificRemainingGas(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.BlockGasLimit = 10
	runtimeCfg.Txs[0] = types.NewTx(&types.LegacyTx{Nonce: 0, Gas: 1})
	runtimeCfg.Txs[1] = types.NewTx(&types.LegacyTx{Nonce: 1, Gas: 1})

	var seen sync.Mutex
	remainingByWorker := make(map[int][]uint64)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		seen.Lock()
		remainingByWorker[workerID] = append(remainingByWorker[workerID], remainingGas)
		seen.Unlock()
		return &ExecutionResult{GasUsed: 1}, nil
	}

	core, err := newPerWorkerTestExecutorCore(runtimeCfg, 2)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}

	tx0, err := core.executeTx(WithWorkerID(context.Background(), 0), 0, 0, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("tx0 execute failed: %v", err)
	}
	if _, err := core.commitTx(0, tx0, 1); err != nil {
		t.Fatalf("tx0 commit failed: %v", err)
	}
	core.releaseExecutionData(tx0)

	tx1, err := core.executeTx(WithWorkerID(context.Background(), 1), 1, 1, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("tx1 execute failed: %v", err)
	}
	core.releaseExecutionData(tx1)

	if got := remainingByWorker[0]; len(got) != 1 || got[0] != 10 {
		t.Fatalf("unexpected worker 0 remaining gas samples: got %v want [10]", got)
	}
	if got := remainingByWorker[1]; len(got) != 1 || got[0] != 10 {
		t.Fatalf("unexpected worker 1 remaining gas samples: got %v want [10]", got)
	}

	tx0b, err := core.executeTx(WithWorkerID(context.Background(), 0), 0, 0, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("tx0 second execute failed: %v", err)
	}
	core.releaseExecutionData(tx0b)
	if got := remainingByWorker[0]; len(got) != 2 || got[1] != 9 {
		t.Fatalf("unexpected worker 0 remaining gas after local commit: got %v want [10 9]", got)
	}
}

func TestSequentialExecutorFactoryRejectsNilRuntime(t *testing.T) {
	ex, err := NewSequentialExecutorFactory(Config{}, nilRuntimeBuilder{})
	if err == nil {
		t.Fatalf("expected nil runtime error, got nil")
	}
	if err.Error() != "nil runtime" {
		t.Fatalf("unexpected error: got %q want %q", err.Error(), "nil runtime")
	}
	if ex != nil {
		t.Fatalf("expected nil executor on error, got %#v", ex)
	}
}

func TestSequentialValidateExecutorFactoryRejectsNilRuntime(t *testing.T) {
	ex, err := NewSequentialValidateExecutorFactory(Config{Workers: 2}, nilRuntimeBuilder{})
	if err == nil {
		t.Fatalf("expected nil runtime error, got nil")
	}
	if err.Error() != "nil runtime" {
		t.Fatalf("unexpected error: got %q want %q", err.Error(), "nil runtime")
	}
	if ex != nil {
		t.Fatalf("expected nil executor on error, got %#v", ex)
	}
}

func TestSequentialValidateMVCCExecutorFactoryRejectsNilRuntime(t *testing.T) {
	ex, err := NewSequentialValidateMVCCExecutorFactory(Config{Workers: 2}, nilRuntimeBuilder{})
	if err == nil {
		t.Fatalf("expected nil runtime error, got nil")
	}
	if err.Error() != "nil runtime" {
		t.Fatalf("unexpected error: got %q want %q", err.Error(), "nil runtime")
	}
	if ex != nil {
		t.Fatalf("expected nil executor on error, got %#v", ex)
	}
}

func TestDeterministicMVCCExecutorFactoryRejectsNilRuntime(t *testing.T) {
	ex, err := NewDeterministicMVCCExecutorFactory(Config{Workers: 2}, nilRuntimeBuilder{})
	if err == nil {
		t.Fatalf("expected nil runtime error, got nil")
	}
	if err.Error() != "nil runtime" {
		t.Fatalf("unexpected error: got %q want %q", err.Error(), "nil runtime")
	}
	if ex != nil {
		t.Fatalf("expected nil executor on error, got %#v", ex)
	}
}

func TestSequentialExecutorUsesSharedGasAdmission(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newSequentialExecutor(newTestRuntime(1, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, ok := ex.core.gasAdmission.(*sharedGasAdmission); !ok {
		t.Fatalf("sequential executor gas admission type = %T, want *sharedGasAdmission", ex.core.gasAdmission)
	}
}

func TestSequentialValidateExecutorUsesSharedGasAdmission(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(1, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, ok := ex.core.gasAdmission.(*sharedGasAdmission); !ok {
		t.Fatalf("sequential-validate executor gas admission type = %T, want *sharedGasAdmission", ex.core.gasAdmission)
	}
}

func TestPerWorkerGasAdmissionExhaustionDoesNotMutateOtherWorkers(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.BlockGasLimit = 3
	runtimeCfg.Txs[0] = types.NewTx(&types.LegacyTx{Nonce: 0, Gas: 3})
	runtimeCfg.Txs[1] = types.NewTx(&types.LegacyTx{Nonce: 1, Gas: 1})
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if parsed.(int) != txIndex {
			return nil, fmt.Errorf("parsed tx mismatch")
		}
		gasUsed := uint64(1)
		if txIndex == 0 {
			gasUsed = 4
		}
		return &ExecutionResult{GasUsed: gasUsed}, nil
	}

	core, err := newPerWorkerTestExecutorCore(runtimeCfg, 2)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}

	tx0, err := core.executeTx(WithWorkerID(context.Background(), 0), 0, 0, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("tx0 execute failed: %v", err)
	}
	defer core.releaseExecutionData(tx0)

	if _, err := core.commitTx(0, tx0, 1); err == nil || err.Error() != "gas limit reached" {
		t.Fatalf("expected gas limit reached for worker 0, got %v", err)
	}

	remaining0, err := core.remainingGas(0)
	if err != nil {
		t.Fatalf("worker 0 remaining gas: %v", err)
	}
	remaining1, err := core.remainingGas(1)
	if err != nil {
		t.Fatalf("worker 1 remaining gas: %v", err)
	}
	if remaining0 != 3 {
		t.Fatalf("worker 0 remaining gas changed on failed commit: got %d want 3", remaining0)
	}
	if remaining1 != 3 {
		t.Fatalf("worker 1 remaining gas changed on other worker failure: got %d want 3", remaining1)
	}
}

func TestDeterministicExecutorUsesPerWorkerGasAdmission(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.BlockGasLimit = 17
	ex, err := newDeterministicExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	admission, ok := ex.core.gasAdmission.(*perWorkerGasAdmission)
	if !ok {
		t.Fatalf("deterministic executor gas admission type = %T, want *perWorkerGasAdmission", ex.core.gasAdmission)
	}
	if len(admission.remaining) != 2 {
		t.Fatalf("unexpected per-worker gas slots: got %d want 2", len(admission.remaining))
	}
	for workerID := range admission.remaining {
		if got := admission.remaining[workerID].Load(); got != 17 {
			t.Fatalf("worker %d initial gas = %d, want 17", workerID, got)
		}
	}
}

func TestDeterministicExecutorPerWorkerGasDoesNotBreakReceiptCumulativeGas(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := newDeterministicExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	result, err := ex.Run(context.Background())
	if err != nil {
		t.Fatalf("executor run failed: %v", err)
	}

	workersSeen := make(map[int]struct{})
	for txIndex := 0; txIndex < 3; txIndex++ {
		workers := recorder.execWorkers[txIndex]
		if len(workers) != 1 {
			t.Fatalf("expected exactly one execution worker for tx %d, got %v", txIndex, workers)
		}
		workersSeen[workers[0]] = struct{}{}
	}
	if len(workersSeen) < 2 {
		t.Fatalf("expected deterministic run to span multiple workers, got worker assignments %v", recorder.execWorkers)
	}

	want := []uint64{1, 3, 6}
	for i, receipt := range result.Receipts {
		if receipt == nil {
			t.Fatalf("missing receipt for tx %d", i)
		}
		if receipt.CumulativeGasUsed != want[i] {
			t.Fatalf("tx %d cumulative gas mismatch: got %d want %d", i, receipt.CumulativeGasUsed, want[i])
		}
	}
}

// TestDeterministicExecutorContextCancellation verifies that cancelling the
// context causes Run to return a non-nil error promptly.
func TestDeterministicExecutorContextCancellation(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	blocked := make(chan struct{})

	runtimeCfg := newTestRuntime(4, recorder)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		bumpTopLevelGasConsumed(evm, uint64(1000*(txIndex+1)))
		recorder.mu.Lock()
		recorder.execCalls[txIndex]++
		recorder.mu.Unlock()
		if txIndex == 0 {
			<-blocked // block tx0 indefinitely
		}
		return &ExecutionResult{GasUsed: 1}, nil
	}

	ex, err := newDeterministicExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := ex.Run(ctx)
		done <- err
	}()

	cancel()
	close(blocked)

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected error after context cancellation, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Run to exit after cancellation")
	}
}
