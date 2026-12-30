package microbench

import (
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"

	"github.com/ava-labs/libevm/core/vm"
)

func algoVMConfig(workers int) vm.Config {
	return vm.Config{
		ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicExecutorFactory),
		ParallelExecutionWorkers: workers,
		ParallelTxnStateType:     parallel.TxnStateFactoryByType(parallel.TxnStateTypeDelta),
	}
}

var reexecOpNames = map[OperationType]string{ReadOnly: "ReadOnly", WriteOnly: "WriteOnly", ReadWrite: "ReadWrite"}

// TestReexecAlgoVsPrebuilt runs the algorithmic and the prebuilt deterministic
// executors on the SAME cross-worker blocks (cw_lazyopen75): the prebuilt
// schedule is conflict-free (0 re-exec), while the algorithmic executor may
// re-execute — the schedule encodes the postponement the algorithmic executor
// lacks. It logs both re-execution counts and checks the receipt counts agree.
func TestReexecAlgoVsPrebuilt(t *testing.T) {
	const (
		workers       = 4
		perWorkerGas  = 2_000_000
		blockGasLimit = 8_000_000
	)
	for _, op := range []OperationType{WriteOnly, ReadWrite} {
		op := op
		t.Run(reexecOpNames[op], func(t *testing.T) {
			c := newCrossWorkerCase(t, 2, 96, 4, op, workers, perWorkerGas, blockGasLimit)
			core.ClearStats()
			algoReceipts := runChainWithVMConfig(t, c, algoVMConfig(workers), nil, nil)
			algoReexec := reexecutionCount()

			prev := blockexecutor.SetCurrentSchedule(nil)
			defer blockexecutor.SetCurrentSchedule(prev)
			prebuiltCfg := vm.Config{
				ParallelExecutionType:    blockexecutor.Factory(blockexecutor.NewDeterministicPrebuiltExecutorFactory),
				ParallelExecutionWorkers: workers,
				ParallelTxnStateType:     parallel.TxnStateFactoryByType(parallel.TxnStateTypeDelta),
			}
			core.ClearStats()
			prebuiltReceipts := runChainWithVMConfig(t, c, prebuiltCfg,
				func(blockIdx int) { blockexecutor.SetCurrentSchedule(c.schedule[blockIdx]) },
				func(blockIdx int) { blockexecutor.SetCurrentSchedule(sequentialScheduleForBlock(c.deploy[blockIdx])) },
			)
			prebuiltReexec := reexecutionCount()
			t.Logf("op=%s W=%d txns=%d :: ALGORITHMIC reexec=%d   PREBUILT reexec=%d",
				reexecOpNames[op], workers, len(algoReceipts), algoReexec, prebuiltReexec)
			if len(algoReceipts) != len(prebuiltReceipts) {
				t.Fatalf("receipt count mismatch: algo=%d prebuilt=%d", len(algoReceipts), len(prebuiltReceipts))
			}
		})
	}
}
