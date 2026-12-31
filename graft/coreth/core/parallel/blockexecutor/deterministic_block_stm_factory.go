package blockexecutor

import (
	"fmt"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
)

// ExecutorTypeDeterministicBlockSTM selects the deterministic BlockSTM
// executor, Rota-BlockSTM (see DeterministicBlockSTMExecutor).
const ExecutorTypeDeterministicBlockSTM = "deterministic-block-stm"

// deterministicBlockSTMRuntimeBuilder is the extension interface through
// which the factory reaches DefaultRuntimeBuilder's deterministic-block-stm
// runtime constructor. The RuntimeBuilder interface itself is deliberately
// not widened: that would break existing implementers (test builders in
// particular).
type deterministicBlockSTMRuntimeBuilder interface {
	NewDeterministicBlockSTMRuntime() (*parallel.Runtime, error)
}

// NewDeterministicBlockSTMExecutorFactory builds the deterministic BlockSTM
// executor. It requires a builder that can construct the deterministic
// BlockSTM runtime (DefaultRuntimeBuilder does). Both Base and Delta
// TxnState factories are accepted, as with the original BlockSTM executor.
func NewDeterministicBlockSTMExecutorFactory(cfg Config, b Builder) (Executor, error) {
	db, ok := b.(deterministicBlockSTMRuntimeBuilder)
	if !ok {
		return nil, fmt.Errorf("deterministic-block-stm executor requires a builder providing NewDeterministicBlockSTMRuntime, got %T", b)
	}
	r, err := db.NewDeterministicBlockSTMRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	return newDeterministicBlockSTMExecutor(cfg, r)
}
