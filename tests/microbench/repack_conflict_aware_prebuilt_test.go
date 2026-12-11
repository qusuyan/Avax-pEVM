package microbench

import (
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
)

// TestConflictAwarePolicySchedulesRunOnPrebuiltExecutor mirrors the cross-worker
// prebuilt test for the ConflictAwarePolicy: it builds a chain of repacked
// blocks with the policy's emitted schedules, then verifies the prebuilt-schedule
// deterministic executor runs them with receipts identical to the algorithmic
// deterministic executor and with zero re-executions — the no-re-execution
// contract the policy's fixed validation budget depends on.
func TestConflictAwarePolicySchedulesRunOnPrebuiltExecutor(t *testing.T) {
	c := newConflictAwareCase(
		t,
		/*contracts=*/ 2,
		/*txnsPerBlock=*/ 32,
		/*txBlocks=*/ 4,
		/*op=*/ WriteOnly,
		/*workers=*/ 2,
		/*perWorkerGas=*/ 1_000_000,
		/*blockGasLimit=*/ 2_000_000,
	)

	// Reference receipts from the algorithmic deterministic executor (it ignores
	// any installed schedule and derives its own).
	refVMCfg := vm.Config{
		ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicExecutorFactory),
		ParallelExecutionWorkers: 2,
		ParallelTxnStateType:     parallel.TxnStateFactoryByType(parallel.TxnStateTypeDelta),
	}
	refReceipts := runChainWithVMConfig(t, c, refVMCfg, nil, nil)

	prev := blockexecutor.SetCurrentSchedule(nil)
	defer blockexecutor.SetCurrentSchedule(prev)

	prebuiltVMCfg := vm.Config{
		ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicPrebuiltExecutorFactory),
		ParallelExecutionWorkers: 2,
		ParallelTxnStateType:     parallel.TxnStateFactoryByType(parallel.TxnStateTypeDelta),
	}
	core.ClearStats()
	prebuiltReceipts := runChainWithVMConfig(t, c, prebuiltVMCfg,
		func(blockIdx int) {
			blockexecutor.SetCurrentSchedule(c.schedule[blockIdx])
		},
		func(blockIdx int) {
			blockexecutor.SetCurrentSchedule(sequentialScheduleForBlock(c.deploy[blockIdx]))
		},
	)
	if reexec := reexecutionCount(); reexec != 0 {
		t.Fatalf("expected 0 re-executions under prebuilt schedule, got %d", reexec)
	}

	if len(refReceipts) != len(prebuiltReceipts) {
		t.Fatalf("receipt count mismatch: ref=%d prebuilt=%d", len(refReceipts), len(prebuiltReceipts))
	}
	for i := range refReceipts {
		ref := refReceipts[i]
		got := prebuiltReceipts[i]
		if ref.TxHash != got.TxHash {
			t.Fatalf("receipt %d: TxHash mismatch ref=%s prebuilt=%s", i, ref.TxHash, got.TxHash)
		}
		if ref.Status != got.Status {
			t.Fatalf("receipt %d (%s): Status mismatch ref=%d prebuilt=%d", i, ref.TxHash, ref.Status, got.Status)
		}
		if ref.GasUsed != got.GasUsed {
			t.Fatalf("receipt %d (%s): GasUsed mismatch ref=%d prebuilt=%d", i, ref.TxHash, ref.GasUsed, got.GasUsed)
		}
		if ref.CumulativeGasUsed != got.CumulativeGasUsed {
			t.Fatalf("receipt %d (%s): CumulativeGasUsed mismatch ref=%d prebuilt=%d", i, ref.TxHash, ref.CumulativeGasUsed, got.CumulativeGasUsed)
		}
	}
}

// TestConflictAwarePolicyIndependentBlocksRunOnPrebuiltExecutor exercises the
// all-independent path (no conflicts): every tx targets a distinct contract, so
// the policy spreads them across workers and the prebuilt executor must run them
// with zero re-executions and all-successful receipts.
func TestConflictAwarePolicyIndependentBlocksRunOnPrebuiltExecutor(t *testing.T) {
	c := newConflictAwareCase(
		t,
		/*contracts=*/ 64,
		/*txnsPerBlock=*/ 16,
		/*txBlocks=*/ 2,
		/*op=*/ ReadOnly,
		/*workers=*/ 4,
		/*perWorkerGas=*/ 500_000,
		/*blockGasLimit=*/ 2_000_000,
	)

	prev := blockexecutor.SetCurrentSchedule(nil)
	defer blockexecutor.SetCurrentSchedule(prev)

	prebuiltVMCfg := vm.Config{
		ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicPrebuiltExecutorFactory),
		ParallelExecutionWorkers: 4,
		ParallelTxnStateType:     parallel.TxnStateFactoryByType(parallel.TxnStateTypeDelta),
	}
	core.ClearStats()
	prebuiltReceipts := runChainWithVMConfig(t, c, prebuiltVMCfg,
		func(blockIdx int) {
			blockexecutor.SetCurrentSchedule(c.schedule[blockIdx])
		},
		func(blockIdx int) {
			blockexecutor.SetCurrentSchedule(sequentialScheduleForBlock(c.deploy[blockIdx]))
		},
	)
	if reexec := reexecutionCount(); reexec != 0 {
		t.Fatalf("expected 0 re-executions under prebuilt schedule, got %d", reexec)
	}
	for i, rcpt := range prebuiltReceipts {
		if rcpt.Status != types.ReceiptStatusSuccessful {
			t.Fatalf("receipt %d: expected success, got status %d", i, rcpt.Status)
		}
	}
}
