package microbench

import (
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel/blockexecutor"
)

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
