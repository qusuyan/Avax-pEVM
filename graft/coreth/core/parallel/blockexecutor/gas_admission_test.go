package blockexecutor

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	ethparams "github.com/ava-labs/libevm/params"
)

func TestSharedGasAdmissionSharesRemainingGasAcrossWorkers(t *testing.T) {
	// sharedGasAdmission's counter is independent of any EVM and is decremented
	// by commitTx. The integration is what callers actually rely on, so the
	// test drives it through executeTx + commitTx rather than poking the
	// admission directly.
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
		t.Fatalf("shared gas should match across workers after tx0 commit, got worker0=%d worker1=%d want 9", remaining0, remaining1)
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

func TestSharedGasAdmissionChecksGasLimitAtCommit(t *testing.T) {
	// The shared pool admits a transaction when it commits: as for a block's
	// gas pool, the transaction's whole gas limit has to fit in what the
	// transactions before it left, although only the gas it used is consumed.
	// Both transactions execute before either commits, so that nothing but the
	// commit can catch the second one. The test runtime reports txIndex+1 as
	// the gas a transaction used.
	const tx1GasLimit = uint64(50)
	for _, tc := range []struct {
		name       string
		blockLimit uint64
		wantErr    bool
	}{
		// tx0 leaves the pool one gas short of tx1's gas limit.
		{name: "gas limit does not fit", blockLimit: tx1GasLimit, wantErr: true},
		{name: "gas limit just fits", blockLimit: tx1GasLimit + 1, wantErr: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := newRuntimeRecorder(map[int]bool{})
			runtimeCfg := newTestRuntime(2, recorder)
			runtimeCfg.BlockGasLimit = tc.blockLimit
			runtimeCfg.Txs[0] = types.NewTx(&types.LegacyTx{Nonce: 0, Gas: 1})
			runtimeCfg.Txs[1] = types.NewTx(&types.LegacyTx{Nonce: 1, Gas: tx1GasLimit})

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

			if _, err := core.commitTx(0, tx0, 1, 0); err != nil {
				t.Fatalf("tx0 commit failed: %v", err)
			}
			_, err = core.commitTx(1, tx1, 2, 0)
			if tc.wantErr {
				if err == nil || err.Error() != "gas limit reached" {
					t.Fatalf("expected gas limit reached for tx1, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("tx1 commit failed: %v", err)
			}
			// Only the gas the two transactions used has left the pool.
			remaining, err := core.remainingGas(0)
			if err != nil {
				t.Fatalf("remaining gas: %v", err)
			}
			if want := tc.blockLimit - 1 - 2; remaining != want {
				t.Fatalf("unexpected remaining gas: got %d want %d", remaining, want)
			}
		})
	}
}

func TestPerWorkerGasAdmissionIsolatesWorkers(t *testing.T) {
	// perWorkerGasAdmission derives each worker's remaining gas from its
	// EVM's top-level gas counter, so the isolation property reduces to
	// "advancing one worker's EVM counter does not change another worker's
	// remaining gas".
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(0, recorder)
	runtimeCfg.BlockGasLimit = 100

	core, err := newPerWorkerTestExecutorCore(runtimeCfg, 2)
	if err != nil {
		t.Fatalf("new executor core: %v", err)
	}

	bumpTopLevelGasConsumed(core.evmByWorker[0], 1)
	remaining0, err := core.remainingGas(0)
	if err != nil {
		t.Fatalf("worker 0 remaining gas: %v", err)
	}
	remaining1, err := core.remainingGas(1)
	if err != nil {
		t.Fatalf("worker 1 remaining gas: %v", err)
	}
	if remaining0 != 99 {
		t.Fatalf("unexpected worker 0 remaining gas: got %d want 99", remaining0)
	}
	if remaining1 != 100 {
		t.Fatalf("worker 1 should be unchanged by worker 0 consumption: got %d want 100", remaining1)
	}

	bumpTopLevelGasConsumed(core.evmByWorker[1], 2)
	remaining0, err = core.remainingGas(0)
	if err != nil {
		t.Fatalf("worker 0 remaining gas after worker 1 consumption: %v", err)
	}
	remaining1, err = core.remainingGas(1)
	if err != nil {
		t.Fatalf("worker 1 remaining gas after consumption: %v", err)
	}
	if remaining0 != 99 || remaining1 != 98 {
		t.Fatalf("per-worker gas should stay isolated, got worker0=%d worker1=%d want 99/98", remaining0, remaining1)
	}
}

func TestPerWorkerGasAdmissionExecuteUsesWorkerSpecificRemainingGas(t *testing.T) {
	// Verify that ExecuteTx observes the worker-specific remainingGas argument,
	// derived from limit - evm.TopLevelGasConsumed(workerID). The pre-charge in
	// executeTx (ethparams.TxGas when the alignment knob is off) is reflected
	// in every sample, and any additional EVM-side consumption between calls
	// shows up in the next sample for the same worker only.
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	const blockLimit = uint64(1_000_000)
	runtimeCfg.BlockGasLimit = blockLimit
	runtimeCfg.Txs[0] = types.NewTx(&types.LegacyTx{Nonce: 0, Gas: ethparams.TxGas})
	runtimeCfg.Txs[1] = types.NewTx(&types.LegacyTx{Nonce: 1, Gas: ethparams.TxGas})

	var seen sync.Mutex
	remainingByWorker := make(map[int][]uint64)
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		seen.Lock()
		remainingByWorker[workerID] = append(remainingByWorker[workerID], remainingGas)
		seen.Unlock()
		// Burn a small additional amount on the EVM-side counter so the next
		// sample on the same worker observably differs.
		bumpTopLevelGasConsumed(evm, 100)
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
	core.releaseExecutionData(tx0)

	tx1, err := core.executeTx(WithWorkerID(context.Background(), 1), 1, 1, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("tx1 execute failed: %v", err)
	}
	core.releaseExecutionData(tx1)

	wantFirstSample := blockLimit - ethparams.TxGas
	if got := remainingByWorker[0]; len(got) != 1 || got[0] != wantFirstSample {
		t.Fatalf("unexpected worker 0 remaining gas samples: got %v want [%d]", got, wantFirstSample)
	}
	if got := remainingByWorker[1]; len(got) != 1 || got[0] != wantFirstSample {
		t.Fatalf("unexpected worker 1 remaining gas samples: got %v want [%d]", got, wantFirstSample)
	}

	tx0b, err := core.executeTx(WithWorkerID(context.Background(), 0), 0, 0, parallel.ERROR_VERSION)
	if err != nil {
		t.Fatalf("tx0 second execute failed: %v", err)
	}
	core.releaseExecutionData(tx0b)
	// Worker 0's second pass should see the post-tx0 EVM gas (an additional
	// TxGas pre-charge plus the 100 burned during the prior ExecuteTx)
	// subtracted; worker 1 must remain unaffected.
	wantSecondSampleW0 := blockLimit - 2*ethparams.TxGas - 100
	if got := remainingByWorker[0]; len(got) != 2 || got[1] != wantSecondSampleW0 {
		t.Fatalf("unexpected worker 0 remaining gas after own consumption: got %v want second sample %d", got, wantSecondSampleW0)
	}
	if got := remainingByWorker[1]; len(got) != 1 {
		t.Fatalf("worker 1 sample count should be unchanged by worker 0 work, got %v", got)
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

func TestDeterministicExecutorFactoryRejectsNilRuntime(t *testing.T) {
	ex, err := NewDeterministicExecutorFactory(Config{Workers: 2}, nilRuntimeBuilder{})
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
	// When one worker uses up its per-worker gas limit, it must be refused its
	// next execution with "gas limit reached" AND the other worker's remaining
	// gas must be untouched (per-worker isolation). The remaining budget is
	// derived from each worker's EVM top-level counter, so the exhausted
	// worker cannot leak state into another worker.
	//
	// A per-worker budget is checked when an execution starts, not when it
	// commits: the transaction that used the budget up still commits.
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	const blockLimit = uint64(1_000_000)
	runtimeCfg.BlockGasLimit = blockLimit
	runtimeCfg.Txs[0] = types.NewTx(&types.LegacyTx{Nonce: 0, Gas: 100})
	runtimeCfg.Txs[1] = types.NewTx(&types.LegacyTx{Nonce: 1, Gas: 100})
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if parsed.(int) != txIndex {
			return nil, fmt.Errorf("parsed tx mismatch")
		}
		// Worker 0 consumes all but a tiny sliver of the per-worker budget.
		// Worker 1's EVM is left untouched.
		if txIndex == 0 {
			bumpTopLevelGasConsumed(evm, blockLimit-ethparams.TxGas-1)
		}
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
	defer core.releaseExecutionData(tx0)

	// Less than tx0's gas limit remains on worker 0 now, which is no reason not
	// to commit it: it has already been charged for.
	if remaining0, err := core.remainingGas(0); err != nil || remaining0 >= runtimeCfg.Txs[0].Gas() {
		t.Fatalf("worker 0 should have less than tx0's gas limit left, got %d (err %v)", remaining0, err)
	}
	if _, err := core.commitTx(0, tx0, 1, 0); err != nil {
		t.Fatalf("tx0 commit failed: %v", err)
	}

	// Worker 0 cannot start another execution.
	if _, err := core.executeTx(WithWorkerID(context.Background(), 0), 0, 1, parallel.ERROR_VERSION); err == nil || err.Error() != "gas limit reached" {
		t.Fatalf("expected gas limit reached for worker 0, got %v", err)
	}

	// Worker 1 was never touched — its EVM counter is still zero, so its
	// remaining budget remains the full block limit.
	remaining1, err := core.remainingGas(1)
	if err != nil {
		t.Fatalf("worker 1 remaining gas: %v", err)
	}
	if remaining1 != blockLimit {
		t.Fatalf("worker 1 remaining gas changed on other worker failure: got %d want %d", remaining1, blockLimit)
	}
}

func TestDeterministicExecutorUsesPerWorkerGasAdmission(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.BlockGasLimit = 17
	ex, err := newDeterministicTestExecutor(Config{Workers: 2}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	admission, ok := ex.core.gasAdmission.(*perWorkerGasAdmission)
	if !ok {
		t.Fatalf("deterministic executor gas admission type = %T, want *perWorkerGasAdmission", ex.core.gasAdmission)
	}
	if admission.workerCount != 2 {
		t.Fatalf("unexpected per-worker gas worker count: got %d want 2", admission.workerCount)
	}
	if admission.initialGas != 17 {
		t.Fatalf("unexpected per-worker initial gas: got %d want 17", admission.initialGas)
	}
	// Before any worker EVM has consumed gas, RemainingGas must equal the
	// configured limit for every worker; the value is derived live from each
	// worker EVM's top-level counter (which starts at zero).
	for workerID := 0; workerID < admission.workerCount; workerID++ {
		got, err := admission.RemainingGas(workerID)
		if err != nil {
			t.Fatalf("worker %d remaining gas: %v", workerID, err)
		}
		if got != 17 {
			t.Fatalf("worker %d initial remaining gas = %d, want 17", workerID, got)
		}
	}
}

func TestDeterministicSharedGasExecutorUsesSharedGasAdmission(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	runtimeCfg.BlockGasLimit = 17
	ex, err := newDeterministicExecutor(Config{Workers: 2}, runtimeCfg, func(_ int) gasAdmission {
		return newSharedGasAdmission(runtimeCfg.BlockGasLimit)
	})
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}

	admission, ok := ex.core.gasAdmission.(*sharedGasAdmission)
	if !ok {
		t.Fatalf("shared-gas deterministic executor gas admission type = %T, want *sharedGasAdmission", ex.core.gasAdmission)
	}
	// The shared admission seeds remaining gas from the block limit and serves
	// the same value to every worker.
	for workerID := 0; workerID < 2; workerID++ {
		got, err := admission.RemainingGas(workerID)
		if err != nil {
			t.Fatalf("worker %d remaining gas: %v", workerID, err)
		}
		if got != 17 {
			t.Fatalf("worker %d initial remaining gas = %d, want 17", workerID, got)
		}
	}
}

func TestDeterministicSharedGasExecutorFactoryRejectsNilRuntime(t *testing.T) {
	ex, err := NewDeterministicSharedGasExecutorFactory(Config{Workers: 2}, nilRuntimeBuilder{})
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

func TestFactoryByTypeResolvesDeterministicSharedGas(t *testing.T) {
	got := FactoryByType(ExecutorTypeDeterministicSharedGas)
	if got == nil {
		t.Fatalf("FactoryByType(%q) = nil, want non-nil", ExecutorTypeDeterministicSharedGas)
	}
	if _, err := got(Config{Workers: 1}, nilRuntimeBuilder{}); err == nil || err.Error() != "nil runtime" {
		t.Fatalf("resolved factory did not behave like NewDeterministicSharedGasExecutorFactory: %v", err)
	}
}

// fixedRuntimeBuilder returns the same pre-built *Runtime from every
// constructor. It is just enough for tests that need to drive an executor
// factory through its real public entry point.
type fixedRuntimeBuilder struct {
	runtime *Runtime
}

func (b fixedRuntimeBuilder) NewLastWriterWinsRuntime() (*Runtime, error) { return b.runtime, nil }
func (b fixedRuntimeBuilder) NewMVCCRuntime() (*Runtime, error)           { return b.runtime, nil }
func (b fixedRuntimeBuilder) NewBlockSTMRuntime() (*Runtime, error)       { return b.runtime, nil }

// TestDeterministicSharedGasExecutorDoublesBlockGasLimit pins the
// measurement-mode budget rule: the shared admission must be seeded with
// 2x the block gas limit so worst-case re-execution (every tx re-runs once)
// cannot starve the pool. See deterministicSharedGasBudgetMultiplier.
func TestDeterministicSharedGasExecutorDoublesBlockGasLimit(t *testing.T) {
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(0, recorder)
	runtimeCfg.BlockGasLimit = 17

	ex, err := NewDeterministicSharedGasExecutorFactory(Config{Workers: 2}, fixedRuntimeBuilder{runtime: runtimeCfg})
	if err != nil {
		t.Fatalf("new executor failed: %v", err)
	}
	detEx, ok := ex.(*DeterministicExecutor)
	if !ok {
		t.Fatalf("factory returned %T, want *DeterministicExecutor", ex)
	}
	admission, ok := detEx.core.gasAdmission.(*sharedGasAdmission)
	if !ok {
		t.Fatalf("expected *sharedGasAdmission, got %T", detEx.core.gasAdmission)
	}
	want := uint64(17) * deterministicSharedGasBudgetMultiplier
	got, err := admission.RemainingGas(0)
	if err != nil {
		t.Fatalf("remaining gas: %v", err)
	}
	if got != want {
		t.Fatalf("shared-gas budget = %d, want %d (= block limit %d * %d)", got, want, runtimeCfg.BlockGasLimit, deterministicSharedGasBudgetMultiplier)
	}
}
