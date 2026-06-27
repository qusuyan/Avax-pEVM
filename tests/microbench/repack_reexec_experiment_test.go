package microbench

import (
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"strconv"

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

// TestReexecSkipVsRespectWAW is the core experiment: run the ALGORITHMIC
// deterministic executor (which derives its own schedule) on blocks packed two
// ways from the same tx stream —
//
//   - cross_worker:          treats commutative balance deltas as non-conflicts
//     (skip-WAW), so block tx order = validation order with
//     the coinbase chain removed;
//   - cross_worker_foldwaw:  treats them as ordinary writes (respect-WAW), so the
//     coinbase WAW chains every tx into ~source order.
//
// The executor itself is identical; only the block's tx order/grouping differs.
// If skip-WAW shows more re-executions, the commutative-as-non-conflict packing
// is what hurts the deterministic executor.
func TestReexecSkipVsRespectWAW(t *testing.T) {
	const (
		workers       = 4
		perWorkerGas  = 2_000_000
		blockGasLimit = 8_000_000
	)
	// Sweep conflict density via contract count: few contracts = high per-key
	// contention; many contracts = sparse conflicts far apart in source order.
	for _, contracts := range []int{1, 4, 16, 64} {
		contracts := contracts
		op := ReadWrite
		t.Run(reexecOpNames[op]+"/contracts="+strconv.Itoa(contracts), func(t *testing.T) {
			run := func(policyName string) (int64, int) {
				c := newTunableCase(t, policyName, contracts, 96 /*txnsPerBlock*/, 4 /*txBlocks*/, op, workers, perWorkerGas, blockGasLimit)
				core.ClearStats()
				receipts := runChainWithVMConfig(t, c, algoVMConfig(workers), nil, nil)
				return reexecutionCount(), len(receipts)
			}
			skip, n := run("cross_worker")            // skip-WAW
			respect, _ := run("cross_worker_foldwaw") // respect-WAW
			t.Logf("contracts=%d txns=%d :: ALGORITHMIC reexec  skip-WAW=%d  respect-WAW=%d  (skip-respect=%+d)",
				contracts, n, skip, respect, skip-respect)
		})
	}
}

// TestReexecAlgoVsPrebuilt (context): on the SAME skip-WAW blocks, the prebuilt
// schedule is conflict-free (0 re-exec) while the algorithmic executor re-executes
// — the schedule encodes the postponement the algorithmic executor lacks.
func TestReexecAlgoVsPrebuilt(t *testing.T) {
	const (
		workers       = 4
		perWorkerGas  = 2_000_000
		blockGasLimit = 8_000_000
	)
	for _, op := range []OperationType{WriteOnly, ReadWrite} {
		op := op
		t.Run(reexecOpNames[op], func(t *testing.T) {
			c := newTunableCase(t, "cross_worker", 2, 96, 4, op, workers, perWorkerGas, blockGasLimit)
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
