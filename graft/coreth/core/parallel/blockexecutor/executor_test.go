package blockexecutor

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	coreparams "github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/libevm/stateconf"
)

type testRuntimeBuilder struct {
	runtime *Runtime
}

func (b testRuntimeBuilder) NewLastWriterWinsRuntime() (*Runtime, error) { return b.runtime, nil }
func (b testRuntimeBuilder) NewMVCCRuntime() (*Runtime, error)           { return b.runtime, nil }

type runtimeRecorder struct {
	mu sync.Mutex

	parseCalls       map[int]int
	execCalls        map[int]int
	validateCalls    map[int]int
	validateWorkers  map[int][]int
	commitOrder      []int
	failValidateOnce map[int]bool

	execHook func(ctx context.Context, txIndex int) error
}

func newRuntimeRecorder(failValidateOnce map[int]bool) *runtimeRecorder {
	return &runtimeRecorder{
		parseCalls:       make(map[int]int),
		execCalls:        make(map[int]int),
		validateCalls:    make(map[int]int),
		validateWorkers:  make(map[int][]int),
		failValidateOnce: failValidateOnce,
	}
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
		Txs:             txs,
		BlockState:      stubBlockState{},
		BlockGasLimit:   10_000_000,
		TxnStateFactory: parallel.NewParallelBaseTxnState,
		NewWorkerEVM: func(workerID int, state vm.StateDB) (*vm.EVM, error) {
			return vm.NewEVM(vm.BlockContext{}, vm.TxContext{}, state, coreparams.TestChainConfig, vm.Config{}), nil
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
			recorder.mu.Lock()
			recorder.execCalls[txIndex]++
			recorder.mu.Unlock()
			return &ExecutionResult{GasUsed: uint64(txIndex + 1)}, nil
		},
		ValidateTx: func(ctx context.Context, txIndex int, txState parallel.TxnState, snapshotVersion parallel.ObjectVersion, workerID int) (bool, error) {
			recorder.mu.Lock()
			defer recorder.mu.Unlock()
			recorder.validateCalls[txIndex]++
			recorder.validateWorkers[txIndex] = append(recorder.validateWorkers[txIndex], workerID)
			if recorder.failValidateOnce[txIndex] {
				delete(recorder.failValidateOnce, txIndex)
				return false, nil
			}
			return true, nil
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

func TestSequentialValidateExecutorCommitOrder(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := NewSequentialValidateExecutor(Config{Workers: 4}, newTestRuntime(6, recorder))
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

func TestSequentialValidateExecutorDirectRerunOnValidationFailure(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{2: true})
	ex, err := NewSequentialValidateExecutor(Config{Workers: 3}, newTestRuntime(5, recorder))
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
	ex, err := NewSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	if _, err := ex.Run(context.Background()); err == nil {
		t.Fatalf("expected error, got nil")
	}
}

func TestSequentialValidateExecutorPassesWorkerContextToValidate(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := NewSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(4, recorder))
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
	ex, err := NewSequentialValidateExecutor(Config{Workers: 2}, newTestRuntime(3, recorder))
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

func TestSequentialExecutorCommitOrder(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	ex, err := NewSequentialExecutor(newTestRuntime(4, recorder))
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
	ex, err := NewSequentialExecutor(newTestRuntime(3, recorder))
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
