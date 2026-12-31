package blockexecutor

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	ethcore "github.com/ava-labs/libevm/core"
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
	// derived from limit - evm.TopLevelGasConsumed(workerID). executeTx samples
	// it before its own TxGas pre-charge, so the pre-charge of an attempt is
	// reflected only in later samples, and any additional EVM-side
	// consumption shows up in the next sample for the same worker only.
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

	wantFirstSample := blockLimit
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
	// Worker 0's second pass should see the post-tx0 EVM gas (the first
	// attempt's TxGas pre-charge plus the 100 burned during its ExecuteTx)
	// subtracted; worker 1 must remain unaffected.
	wantSecondSampleW0 := blockLimit - ethparams.TxGas - 100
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
	// When one worker overshoots its per-worker gas limit, the commit-time
	// "gas limit reached" error path must still fire AND the other worker's
	// remaining gas must be untouched (per-worker isolation). The remaining
	// budget is derived from each worker's EVM top-level counter, so the
	// failed commit cannot leak state into another worker.
	recorder := newRuntimeRecorder(map[int]bool{})
	runtimeCfg := newTestRuntime(2, recorder)
	const blockLimit = uint64(1_000_000)
	runtimeCfg.BlockGasLimit = blockLimit
	// Worker 0's tx has a per-tx Gas large enough to trigger the
	// "txGasLimit > remainingGas" path after the EVM consumes more gas than
	// the block budget would allow on its own.
	runtimeCfg.Txs[0] = types.NewTx(&types.LegacyTx{Nonce: 0, Gas: 100})
	runtimeCfg.Txs[1] = types.NewTx(&types.LegacyTx{Nonce: 1, Gas: 100})
	runtimeCfg.ExecuteTx = func(ctx context.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		if parsed.(int) != txIndex {
			return nil, fmt.Errorf("parsed tx mismatch")
		}
		// With executeTx's TxGas pre-charge, worker 0 consumes all but 1 gas
		// of its per-worker budget, so the remaining < txGasLimit check fires
		// at commit time. Worker 1's EVM is left untouched.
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

	if _, err := core.commitTx(0, tx0, 1, 0); err == nil || err.Error() != "gas limit reached" {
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

// exactFitProbe stands in for the EVM's block-level check and gas
// accounting. Like buyGas, its ExecuteTx fails a transaction whose declared
// gas limit exceeds the gas pool it is given (remainingGas). Otherwise the
// transaction uses its whole gas limit: executeTx has pre-charged TxGas, and
// ExecuteTx charges the rest. Per transaction, it records the execution
// attempts, the gas pool, and the worker's gas when the attempt ends.
type exactFitProbe struct {
	mu     sync.Mutex
	calls  map[int]int
	pool   map[int]uint64
	endGas map[int]uint64
}

func newExactFitProbe() *exactFitProbe {
	return &exactFitProbe{
		calls:  make(map[int]int),
		pool:   make(map[int]uint64),
		endGas: make(map[int]uint64),
	}
}

func (p *exactFitProbe) executeTx(txs types.Transactions) func(context.Context, int, int, any, parallel.TxnState, *vm.EVM, uint64) (*ExecutionResult, error) {
	return func(_ context.Context, _ int, txIndex int, _ any, _ parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		gasLimit := txs[txIndex].Gas()
		p.mu.Lock()
		defer p.mu.Unlock()
		p.calls[txIndex]++
		p.pool[txIndex] = remainingGas
		if gasLimit > remainingGas {
			return &ExecutionResult{Err: ethcore.ErrGasLimitReached}, nil
		}
		bumpTopLevelGasConsumed(evm, gasLimit-ethparams.TxGas)
		p.endGas[txIndex] = evm.TopLevelGasConsumed()
		return &ExecutionResult{GasUsed: gasLimit}, nil
	}
}

func exactFitTxs(gas0, gas1 uint64) types.Transactions {
	return types.Transactions{
		types.NewTx(&types.LegacyTx{Nonce: 0, Gas: gas0}),
		types.NewTx(&types.LegacyTx{Nonce: 1, Gas: gas1}),
	}
}

func runExactFitRotaOCC(t *testing.T, txs types.Transactions, blockLimit uint64, probe *exactFitProbe) (RunResult, error) {
	t.Helper()
	runtimeCfg := newTestRuntime(len(txs), newRuntimeRecorder(nil))
	runtimeCfg.Txs = txs
	runtimeCfg.BlockGasLimit = blockLimit
	runtimeCfg.ExecuteTx = probe.executeTx(txs)
	ex, err := newDeterministicTestExecutor(Config{Workers: 1}, runtimeCfg)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	return ex.Run(context.Background())
}

func runExactFitRotaBlockSTM(t *testing.T, txs types.Transactions, blockLimit uint64, probe *exactFitProbe) (RunResult, error) {
	t.Helper()
	block := &detTestBlock{txCount: len(txs), blockGasLimit: blockLimit}
	statedb := newDetTestStateDB(t, nil)
	blockState := parallel.NewStateDBDeterministicBlockSTMBlockState(statedb, block.txHashes(txs), 1)
	rt := block.newRuntime(t, blockState, statedb, nil)
	rt.Txs = txs
	rt.ExecuteTx = probe.executeTx(txs)
	ex, err := newDeterministicBlockSTMExecutor(Config{Workers: 1}, rt)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	return ex.Run(context.Background())
}

func runExactFitRotaPrebuilt(t *testing.T, txs types.Transactions, blockLimit uint64, probe *exactFitProbe) (RunResult, error) {
	t.Helper()
	runtimeCfg := newTestRuntime(len(txs), newRuntimeRecorder(nil))
	runtimeCfg.Txs = txs
	runtimeCfg.BlockGasLimit = blockLimit
	runtimeCfg.ExecuteTx = probe.executeTx(txs)
	// Every task starts at the worker's gas: E(0) at 0, V(0) where E(0)
	// ends, E(1) after V(0)'s +1 commit bump, and V(1) where E(1) ends.
	gas0, gas1 := txs[0].Gas(), txs[1].Gas()
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: gas0, WorkerID: 0}},
		{Execute: TaskSlot{Gas: gas0 + 1, WorkerID: 0}, Validate: TaskSlot{Gas: gas0 + 1 + gas1, WorkerID: 0}},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, runtimeCfg, sched)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	return ex.Run(context.Background())
}

// TestPerWorkerAdmissionExactFit pins the fit rule under per-worker budgets.
// As in the EVM's block-level check, a transaction whose declared gas limit
// equals its worker's remaining budget is admitted and executes, filling the
// budget exactly, and one whose limit is 1 gas more is rejected. Both
// transactions run on the only worker, and tx 0 uses its whole gas limit, so
// the budget left for tx 1 is the block limit less tx 0's gas and the +1
// bookkeeping bumps the executor charges in between.
func TestPerWorkerAdmissionExactFit(t *testing.T) {
	const (
		blockLimit = uint64(100_000)
		tx0Gas     = uint64(30_000)
	)
	for _, tc := range []struct {
		name string
		run  func(*testing.T, types.Transactions, uint64, *exactFitProbe) (RunResult, error)
		// budget is the worker's remaining budget when tx 1 is admitted.
		budget uint64
		// checkedBeforeExecution is set for the executors that check fit
		// before a worker executes a transaction; Rota-Prebuilt relies on
		// the EVM's check against the gas pool.
		checkedBeforeExecution bool
	}{
		// The +1 commit bump of tx 0.
		{name: "rota-occ", run: runExactFitRotaOCC, budget: blockLimit - tx0Gas - 1, checkedBeforeExecution: true},
		// The +1 bumps that end the execution and the validation of tx 0.
		{name: "rota-block-stm", run: runExactFitRotaBlockSTM, budget: blockLimit - tx0Gas - 2, checkedBeforeExecution: true},
		// The +1 commit bump of tx 0.
		{name: "rota-prebuilt", run: runExactFitRotaPrebuilt, budget: blockLimit - tx0Gas - 1},
	} {
		t.Run(tc.name+"/exact", func(t *testing.T) {
			probe := newExactFitProbe()
			res, err := tc.run(t, exactFitTxs(tx0Gas, tc.budget), blockLimit, probe)
			if err != nil {
				t.Fatalf("a transaction whose gas limit equals the remaining budget must be admitted and execute: %v", err)
			}
			if len(res.Receipts) != 2 || res.Receipts[1] == nil || res.Receipts[1].GasUsed != tc.budget {
				t.Fatalf("tx 1 must produce a receipt with gas used %d, got %+v", tc.budget, res.Receipts)
			}
			if got := probe.pool[1]; got != tc.budget {
				t.Fatalf("tx 1 gas pool = %d, want the remaining budget %d", got, tc.budget)
			}
			if got := probe.endGas[1]; got != blockLimit {
				t.Fatalf("worker gas after tx 1 = %d, want exactly the budget %d", got, blockLimit)
			}
		})
		t.Run(tc.name+"/over-by-1", func(t *testing.T) {
			probe := newExactFitProbe()
			_, err := tc.run(t, exactFitTxs(tx0Gas, tc.budget+1), blockLimit, probe)
			requireGasLimitReachedAt(t, err, 1)
			wantCalls := 1
			if tc.checkedBeforeExecution {
				wantCalls = 0
			}
			if got := probe.calls[1]; got != wantCalls {
				t.Fatalf("tx 1 executed %d times, want %d", got, wantCalls)
			}
		})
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
