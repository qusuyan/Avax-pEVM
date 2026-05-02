package microbench

import (
	"context"
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
	"github.com/ava-labs/libevm/core/vm"
)

type recordingExecutor struct {
	sawAligned bool
}

func (e *recordingExecutor) Run(context.Context) (blockexecutor.RunResult, error) {
	e.sawAligned = vm.AlignSchedulerGasWithExecutionTime
	return blockexecutor.RunResult{}, nil
}

func TestNormalizeBenchmarkTxnStateTypeSkipCoinbase(t *testing.T) {
	core.SkipCoinbase = false
	t.Cleanup(func() {
		core.SkipCoinbase = false
	})

	if got := normalizeBenchmarkTxnStateType(txnStateTypeSkipCoinbase); got != parallel.TxnStateTypeBase {
		t.Fatalf("expected %q to normalize to %q, got %q", txnStateTypeSkipCoinbase, parallel.TxnStateTypeBase, got)
	}
	if !core.SkipCoinbase {
		t.Fatal("expected skip-coinbase txn state type to set core.SkipCoinbase")
	}
}

func TestNormalizeBenchmarkTxnStateTypeBase(t *testing.T) {
	core.SkipCoinbase = true
	t.Cleanup(func() {
		core.SkipCoinbase = false
	})

	if got := normalizeBenchmarkTxnStateType(parallel.TxnStateTypeBase); got != parallel.TxnStateTypeBase {
		t.Fatalf("expected base txn state type to stay base, got %q", got)
	}
	if core.SkipCoinbase {
		t.Fatal("expected base txn state type to reset core.SkipCoinbase to false")
	}
}

func TestAlignedSchedulerGasExecutorEnablesAndRestoresKnob(t *testing.T) {
	prev := vm.AlignSchedulerGasWithExecutionTime
	vm.AlignSchedulerGasWithExecutionTime = false
	t.Cleanup(func() {
		vm.AlignSchedulerGasWithExecutionTime = prev
	})

	inner := &recordingExecutor{}
	_, err := alignedSchedulerGasExecutor{inner: inner}.Run(context.Background())
	if err != nil {
		t.Fatalf("aligned executor run failed: %v", err)
	}
	if !inner.sawAligned {
		t.Fatal("expected aligned executor to enable scheduler gas alignment during run")
	}
	if vm.AlignSchedulerGasWithExecutionTime {
		t.Fatal("expected aligned executor to restore scheduler gas alignment after run")
	}
}

func TestBuildExecutorCasesIncludesAlignedDeterministicMVCC(t *testing.T) {
	cases := buildExecutorCases()
	for _, c := range cases {
		if c.executorType == executorTypeDeterministicMVCCAligned &&
			c.workers == 4 &&
			c.txnStateType == parallel.TxnStateTypeDelta {
			return
		}
	}
	t.Fatalf("expected executor cases to include %s_w4_%s", executorTypeDeterministicMVCCAligned, parallel.TxnStateTypeDelta)
}

func TestBuildExecutorCasesIncludesBlockSTMBase(t *testing.T) {
	cases := buildExecutorCases()
	for _, c := range cases {
		if c.executorType == blockexecutor.ExecutorTypeBlockSTM &&
			c.workers == 4 &&
			c.txnStateType == parallel.TxnStateTypeBase {
			return
		}
	}
	t.Fatalf("expected executor cases to include %s_w4_%s", blockexecutor.ExecutorTypeBlockSTM, parallel.TxnStateTypeBase)
}

func TestBuildExecutorCasesIncludesBlockSTMDelta(t *testing.T) {
	cases := buildExecutorCases()
	for _, c := range cases {
		if c.executorType == blockexecutor.ExecutorTypeBlockSTM &&
			c.workers == 4 &&
			c.txnStateType == parallel.TxnStateTypeDelta {
			return
		}
	}
	t.Fatalf("expected executor cases to include %s_w4_%s", blockexecutor.ExecutorTypeBlockSTM, parallel.TxnStateTypeDelta)
}
