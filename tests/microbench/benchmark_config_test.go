package microbench

import (
	"testing"

	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
)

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
