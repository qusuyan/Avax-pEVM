package microbench

import (
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/avalanchego/tests/repack"
	"github.com/ava-labs/libevm/core/vm"
)

// newTunableCase builds an end-to-end repack case driven by a named tunable
// cross-worker configuration, so the schedules its V-placement knob emits can
// be checked against the prebuilt deterministic executor exactly as the
// baseline cross-worker policy is.
func newTunableCase(t *testing.T, policyName string, numContracts, txnsPerBlock, txBlocks int, op OperationType, workers, perWorkerGas, blockGasLimit uint64) *crossWorkerCase {
	t.Helper()
	policy, err := repack.NewPolicyByName(policyName, repack.Constraints{
		Workers:          workers,
		GasLimit:         perWorkerGas,
		LookaheadBatches: 1,
	})
	if err != nil {
		t.Fatalf("new tunable policy %q: %v", policyName, err)
	}
	return buildRepackCase(t, policy, numContracts, txnsPerBlock, txBlocks, op, perWorkerGas, blockGasLimit)
}

// TestCrossWorkerTunableSchedulesRunOnPrebuiltExecutor confirms each tunable
// V-placement variant produces schedules the prebuilt deterministic executor
// accepts, with receipts matching the algorithmic executor and zero
// re-executions (the per-tx fixed validation budget invariant).
func TestCrossWorkerTunableSchedulesRunOnPrebuiltExecutor(t *testing.T) {
	variants := []string{"cw_baseline", "cw_vlocal", "cw_vlocalpref", "cw_bestfit", "cw_worstfit", "cw_c1_20", "cw_c2", "cw_fill21k", "cw_fill100k", "cw_fillsender", "cross_worker"}
	for _, name := range variants {
		name := name
		t.Run(name, func(t *testing.T) {
			c := newTunableCase(
				t, name,
				/*contracts=*/ 2,
				/*txnsPerBlock=*/ 32,
				/*txBlocks=*/ 4,
				/*op=*/ WriteOnly,
				/*workers=*/ 2,
				/*perWorkerGas=*/ 1_000_000,
				/*blockGasLimit=*/ 2_000_000,
			)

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
				func(blockIdx int) { blockexecutor.SetCurrentSchedule(c.schedule[blockIdx]) },
				func(blockIdx int) { blockexecutor.SetCurrentSchedule(sequentialScheduleForBlock(c.deploy[blockIdx])) },
			)
			if reexec := reexecutionCount(); reexec != 0 {
				t.Fatalf("%s: expected 0 re-executions under prebuilt schedule, got %d", name, reexec)
			}
			if len(refReceipts) != len(prebuiltReceipts) {
				t.Fatalf("%s: receipt count mismatch: ref=%d prebuilt=%d", name, len(refReceipts), len(prebuiltReceipts))
			}
			for i := range refReceipts {
				ref, got := refReceipts[i], prebuiltReceipts[i]
				if ref.TxHash != got.TxHash {
					t.Fatalf("%s: receipt %d TxHash mismatch ref=%s prebuilt=%s", name, i, ref.TxHash, got.TxHash)
				}
				if ref.Status != got.Status {
					t.Fatalf("%s: receipt %d (%s) Status mismatch ref=%d prebuilt=%d", name, i, ref.TxHash, ref.Status, got.Status)
				}
				if ref.GasUsed != got.GasUsed {
					t.Fatalf("%s: receipt %d (%s) GasUsed mismatch ref=%d prebuilt=%d", name, i, ref.TxHash, ref.GasUsed, got.GasUsed)
				}
				if ref.CumulativeGasUsed != got.CumulativeGasUsed {
					t.Fatalf("%s: receipt %d (%s) CumulativeGasUsed mismatch ref=%d prebuilt=%d", name, i, ref.TxHash, ref.CumulativeGasUsed, got.CumulativeGasUsed)
				}
			}
		})
	}
}
