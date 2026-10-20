package blockexecutor

import "fmt"

// NewInformedExecutorFactory builds the informed executor
// (doc/done/informed_executor_todo.md). It runs on the BlockSTM runtime, since
// the informed executor reuses BlockSTM's txIndex-keyed MVCC block state
// unchanged, and consumes the dependency DAG previously installed via
// SetCurrentDependencyDAG. A nil or missing DAG, or one that does not
// describe the block, is reported as a DependencyDAGError. The Delta
// TxnState factory is assumed, not checked (see InformedExecutor): the DAG
// is recorded with it, and under Base the same block has read-modify-write
// balance updates the DAG does not order.
func NewInformedExecutorFactory(cfg Config, b Builder) (Executor, error) {
	r, err := b.NewBlockSTMRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	dag, err := takeCurrentDependencyDAG()
	if err != nil {
		return nil, err
	}
	return newInformedExecutor(cfg, r, dag)
}
