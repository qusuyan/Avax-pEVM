package blockexecutor

import (
	"context"
	"testing"
	"time"

	"github.com/ava-labs/libevm/core/vm"
	"github.com/stretchr/testify/require"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
)

// TestPrebuiltScheduleOpLatencyTasks checks, with sleeps far longer than
// anything else the tasks do, which work each task's sample covers: the
// task's own work, such as validating, committing and preparing a
// re-execution, is in it, and the time spent applying transactions is not.
func TestPrebuiltScheduleOpLatencyTasks(t *testing.T) {
	const (
		own     = 3 * time.Millisecond  // work of the task's own
		applied = 60 * time.Millisecond // work applying a transaction
		slack   = 20 * time.Millisecond
	)
	vm.ResetOpLatencyStats()
	vm.SetOpLatencyProfiling(true)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.ResetOpLatencyStats()
	})

	// Transaction 1 fails its first validation and is executed again.
	rec := newRuntimeRecorder(map[int]bool{1: true})
	rec.validateHook = func(int, int) { time.Sleep(own) }
	rec.commitHook = func(int) { time.Sleep(own) }
	rt := newTestRuntime(2, rec)
	inner := rt.ExecuteTx
	rt.ExecuteTx = func(ctx context.Context, workerID, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		time.Sleep(own) // such as resetting the EVM
		tx := evm.BeginOpLatencyTx()
		time.Sleep(applied) // ApplyMessage
		res, err := inner(ctx, workerID, txIndex, parsed, txState, evm, remainingGas)
		tx.End(21_000, 0)
		return res, err
	}
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: 23_000, WorkerID: 1}},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, rt, sched)
	require.NoError(t, err)
	_, err = ex.Run(context.Background())
	require.NoError(t, err)

	stats := vm.OpLatencyTaskStats()
	require.Len(t, stats, 2)
	for i, want := range []struct {
		kind  vm.OpLatencyTaskKind
		reads float64
		// The mean of the tasks' own work.
		mean time.Duration
	}{
		// Each applies a transaction and pauses once, around the executor's
		// timing of it.
		{vm.OpLatencyExecuteTask, 1 + 1 + 1, own},
		// Transaction 0 is validated and committed, with two pauses (3
		// reads). Transaction 1 is validated, executed again and committed,
		// with four pauses and a transaction (6 reads).
		{vm.OpLatencyValidateTask, (3 + 6) / 2.0, (2*own + 3*own) / 2},
	} {
		s := stats[i]
		require.Equal(t, want.kind, s.Kind)
		require.Equal(t, uint64(1), s.Gas, "every task is priced at 1 gas")
		require.Equal(t, uint64(len(sched.Txs)), s.Count, "one task of each kind per transaction")
		require.Equal(t, want.reads, s.Reads)
		require.GreaterOrEqualf(t, s.Mean, float64(want.mean), "kind %d: the task's own work is left out", s.Kind)
		require.Lessf(t, s.Mean, float64(want.mean+slack), "kind %d: work not the task's is included", s.Kind)
	}
	txs := vm.OpLatencyTxStats()
	require.Len(t, txs, 1)
	require.Equal(t, uint64(3), txs[0].Count, "two executions and a re-execution")
}

func TestPrebuiltScheduleOpLatencyDisabled(t *testing.T) {
	vm.ResetOpLatencyStats()
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 22_000, WorkerID: 0}},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, newTestRuntime(1, newRuntimeRecorder(nil)), sched)
	require.NoError(t, err)
	_, err = ex.Run(context.Background())
	require.NoError(t, err)
	require.Empty(t, vm.OpLatencyTaskStats())
}
