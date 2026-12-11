package blockexecutor

import (
	"context"
	"slices"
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
	vm.ResetOpLatencyTxRows()
	vm.SetOpLatencyProfiling(true)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.ResetOpLatencyTxRows()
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
		if res != nil {
			res.OpLatencyRows = evm.TakeOpLatencyTxRows()
		}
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

	// Each transaction's rows are those of the execution committed, and the
	// tasks for it. Transaction 1's first execution, and its execute task, are
	// superseded by its re-execution.
	collected := vm.TakeCollectedOpLatencyTxRows()
	require.Len(t, collected, len(sched.Txs))
	var (
		execute  = vm.OpLatencyRow{Kind: vm.OpLatencyTaskRow, Task: vm.OpLatencyExecuteTask, Gas: 1}
		validate = vm.OpLatencyRow{Kind: vm.OpLatencyTaskRow, Task: vm.OpLatencyValidateTask, Gas: 1}
	)
	for i, tx := range collected {
		require.Equal(t, uint64(testBlockNumber), tx.Block)
		require.Equal(t, i, tx.Index)
		samples := make(map[vm.OpLatencyRow]vm.OpLatencyTxRowSample)
		var rows []vm.OpLatencyRow
		for _, s := range tx.Rows.Samples {
			require.Equalf(t, uint64(1), s.Count, "%+v", s.Row)
			samples[s.Row] = s
			rows = append(rows, s.Row)
		}
		want := []vm.OpLatencyRow{{Kind: vm.OpLatencyTxRow, Gas: 21_000}, execute, validate}
		if i == 1 {
			want = slices.Delete(want, 1, 2)
		}
		require.Equal(t, want, rows)

		for _, task := range []struct {
			row   vm.OpLatencyRow
			reads uint64
			// The task's own work.
			own time.Duration
		}{
			// It applies a transaction and pauses once, around the executor's
			// timing of it.
			{execute, 1 + 1 + 1, own},
			// Transaction 0 is validated and committed, with two pauses (3
			// reads). Transaction 1 is validated, executed again and
			// committed, with four pauses and a transaction (6 reads).
			{validate, []uint64{3, 6}[i], []time.Duration{2 * own, 3 * own}[i]},
		} {
			s, ok := samples[task.row]
			if !ok {
				continue
			}
			require.Equalf(t, task.reads, s.Reads, "tx %d %+v", i, task.row)
			require.GreaterOrEqualf(t, s.Nanos, float64(task.own), "tx %d %+v: the task's own work is left out", i, task.row)
			require.Lessf(t, s.Nanos, float64(task.own+slack), "tx %d %+v: work not the task's is included", i, task.row)
		}
		tx.Rows.Release()
	}
}

// TestPrebuiltScheduleOpLatencyValidationGas checks that a validate task is
// recorded against the gas it charges to its worker's clock, the schedule's
// validation gas, and an execute task against its nominal opLatencyTaskGas.
func TestPrebuiltScheduleOpLatencyValidationGas(t *testing.T) {
	vm.ResetOpLatencyTxRows()
	vm.SetOpLatencyProfiling(true)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.ResetOpLatencyTxRows()
	})

	rt := newTestRuntime(1, newRuntimeRecorder(nil))
	inner := rt.ExecuteTx
	rt.ExecuteTx = func(ctx context.Context, workerID, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		tx := evm.BeginOpLatencyTx()
		res, err := inner(ctx, workerID, txIndex, parsed, txState, evm, remainingGas)
		tx.End(21_000, 0)
		if res != nil {
			res.OpLatencyRows = evm.TakeOpLatencyTxRows()
		}
		return res, err
	}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 1}, rt, singleWorkerScheduleWithValidationGas(1, ValidationClockGas))
	require.NoError(t, err)
	_, err = ex.Run(context.Background())
	require.NoError(t, err)

	collected := vm.TakeCollectedOpLatencyTxRows()
	require.Len(t, collected, 1)
	var tasks []vm.OpLatencyRow
	for _, s := range collected[0].Rows.Samples {
		if s.Row.Kind == vm.OpLatencyTaskRow {
			tasks = append(tasks, s.Row)
		}
	}
	require.Equal(t, []vm.OpLatencyRow{
		{Kind: vm.OpLatencyTaskRow, Task: vm.OpLatencyExecuteTask, Gas: opLatencyTaskGas},
		{Kind: vm.OpLatencyTaskRow, Task: vm.OpLatencyValidateTask, Gas: ValidationClockGas},
	}, tasks)
	collected[0].Rows.Release()
}

// TestPrebuiltScheduleOpLatencyTxIndex checks that a transaction's rows are
// collected under its own index when it is validated on a worker other than
// the one with its index.
func TestPrebuiltScheduleOpLatencyTxIndex(t *testing.T) {
	vm.ResetOpLatencyTxRows()
	vm.SetOpLatencyProfiling(true)
	t.Cleanup(func() {
		vm.SetOpLatencyProfiling(false)
		vm.ResetOpLatencyTxRows()
	})
	rt := newTestRuntime(2, newRuntimeRecorder(nil))
	inner := rt.ExecuteTx
	rt.ExecuteTx = func(ctx context.Context, workerID, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error) {
		tx := evm.BeginOpLatencyTx()
		res, err := inner(ctx, workerID, txIndex, parsed, txState, evm, remainingGas)
		// Keyed by the index, to tell the transactions' tallies apart.
		tx.End(21_000+uint64(txIndex), 0)
		if res != nil {
			res.OpLatencyRows = evm.TakeOpLatencyTxRows()
		}
		return res, err
	}
	// Transaction 0 executes on worker 0, transaction 1 on worker 1, and
	// worker 1 validates both.
	sched := &Schedule{Txs: []TxPlacement{
		{Execute: TaskSlot{Gas: 0, WorkerID: 0}, Validate: TaskSlot{Gas: 30_000, WorkerID: 1}},
		{Execute: TaskSlot{Gas: 0, WorkerID: 1}, Validate: TaskSlot{Gas: 31_000, WorkerID: 1}},
	}}
	ex, err := newPrebuiltScheduleExecutor(Config{Workers: 2}, rt, sched)
	require.NoError(t, err)
	_, err = ex.Run(context.Background())
	require.NoError(t, err)

	collected := vm.TakeCollectedOpLatencyTxRows()
	require.Len(t, collected, 2)
	for i, tx := range collected {
		require.Equal(t, i, tx.Index)
		var rows []vm.OpLatencyRow
		for _, s := range tx.Rows.Samples {
			rows = append(rows, s.Row)
		}
		require.Equal(t, []vm.OpLatencyRow{
			{Kind: vm.OpLatencyTxRow, Gas: 21_000 + uint64(i)},
			{Kind: vm.OpLatencyTaskRow, Task: vm.OpLatencyExecuteTask, Gas: 1},
			{Kind: vm.OpLatencyTaskRow, Task: vm.OpLatencyValidateTask, Gas: 1},
		}, rows, "tx %d", i)
		tx.Rows.Release()
	}
}
