package blockexecutor

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
)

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

	if _, err := core.commitTx(0, tx0, 1, 0); err != nil {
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

	if _, err := core.commitTx(1, tx1, 2, 0); err != nil {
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

	if _, err := core.commitTx(0, tx0, 1, 0); err != nil {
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

	if _, err := core.commitTx(1, tx1, 2, 0); err != nil {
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
	if _, err := core.commitTx(0, tx0, 1, 0); err != nil {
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

	if _, err := core.commitTx(0, tx0, 1, 0); err == nil || err.Error() != "gas limit reached" {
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
