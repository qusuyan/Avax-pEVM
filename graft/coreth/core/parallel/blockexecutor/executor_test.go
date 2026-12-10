package blockexecutor

import (
	"context"
	"fmt"
	"math/big"
	"sync"
	"testing"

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
	commitHook   func(txIndex int)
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

type fixedEstimateTxnState struct {
	*recordingTxnState
	estimate uint64
}

func (t *fixedEstimateTxnState) EstimateCommitGas() (uint64, error) {
	return t.estimate, nil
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

func (t *recordingTxnState) CommitTxn(commitVersion parallel.ObjectVersion, commitWorkerID int) error {
	t.recorder.mu.Lock()
	t.recorder.commitVersions[t.txIndex] = append(t.recorder.commitVersions[t.txIndex], commitVersion)
	t.recorder.commitWorkers[t.txIndex] = append(t.recorder.commitWorkers[t.txIndex], commitWorkerID)
	t.recorder.events = append(t.recorder.events, fmt.Sprintf("commit:%d", t.txIndex))
	commitHook := t.recorder.commitHook
	t.recorder.mu.Unlock()
	if commitHook != nil {
		commitHook(t.txIndex)
	}
	return t.TxnState.CommitTxn(commitVersion, commitWorkerID)
}

type stubBlockState struct{}

func (stubBlockState) Exists(common.Address, int, parallel.ObjectVersion) (*parallel.VersionedExistence, error) {
	return &parallel.VersionedExistence{Exists: false, Version: parallel.COMMITTED_VERSION}, nil
}

func (stubBlockState) Read(common.Address, parallel.AccountFieldKey, int, parallel.ObjectVersion) (*parallel.VersionedValue, error) {
	return &parallel.VersionedValue{Value: parallel.INITIAL_STATE_OBJECT_VALUE, Version: parallel.COMMITTED_VERSION}, nil
}

func (stubBlockState) Logs() []*types.Log { return nil }
func (stubBlockState) ApplyWriteSet(int, parallel.ObjectVersion, int, *parallel.TxWriteSet) error {
	return nil
}
func (stubBlockState) AddLogs(int, int, []*types.Log) error                { return nil }
func (stubBlockState) AddPreimages(int, int, map[common.Hash][]byte) error { return nil }
func (stubBlockState) ValidateReadSet(*parallel.TxReadSet, parallel.ObjectVersion, int) bool {
	return true
}
func (stubBlockState) WriteBack(bool) error { return nil }
func (stubBlockState) Commit(uint64, bool, ...stateconf.StateDBCommitOption) (common.Hash, error) {
	return common.Hash{}, nil
}

// testBlockNumber is the number of the block that newTestRuntime executes.
const testBlockNumber = 7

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
				BlockNumber: big.NewInt(testBlockNumber),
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

// newDeterministicTestExecutor wraps the production constructor with the
// per-worker gas admission used by the deterministic executor in production.
// Tests that only care about the scheduler should use this; tests targeting
// admission choice should call newDeterministicExecutor directly.
func newDeterministicTestExecutor(cfg Config, runtimeCfg *Runtime) (*DeterministicExecutor, error) {
	return newDeterministicExecutor(cfg, runtimeCfg, func(workers int) gasAdmission {
		return newPerWorkerGasAdmission(workers, runtimeCfg.BlockGasLimit)
	})
}

type nilRuntimeBuilder struct{}

func (nilRuntimeBuilder) NewLastWriterWinsRuntime() (*Runtime, error) { return nil, nil }
func (nilRuntimeBuilder) NewMVCCRuntime() (*Runtime, error)           { return nil, nil }
func (nilRuntimeBuilder) NewBlockSTMRuntime() (*Runtime, error)       { return nil, nil }

func versionGas(v parallel.ObjectVersion) uint64 {
	return uint64(v) >> deterministicVersionIndexShift
}

func versionIndex(v parallel.ObjectVersion) uint64 {
	return uint64(v) & ((uint64(1) << deterministicVersionIndexShift) - 1)
}

func bumpTopLevelGasConsumed(evm *vm.EVM, delta uint64) {
	// Advance the worker's cumulative scheduler-accounting gas exactly (the
	// validation/commit path, which flushes any pending local batch and adds
	// straight to the shared counter). Used by scheduler tests to set up
	// per-worker gas positions without running the interpreter.
	evm.ConsumeTopLevelGas(delta)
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
		BlockState:      parallel.NewStateDBMVCCBlockState(statedb, []common.Hash{txs[0].Hash(), txs[1].Hash()}, 1, nil),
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
		BlockState:      parallel.NewStateDBMVCCBlockState(statedb, []common.Hash{txs[0].Hash(), txs[1].Hash()}, 1, nil),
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
