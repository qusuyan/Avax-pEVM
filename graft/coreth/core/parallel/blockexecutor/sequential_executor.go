package blockexecutor

import (
	"context"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/core/types"
)

// SequentialExecutor executes transactions in strict tx-index order.
type SequentialExecutor struct {
	core *executorCore
}

func newSequentialExecutor(runtime *Runtime) (*SequentialExecutor, error) {
	core, err := newExecutorCore(runtime, 1, newSharedGasAdmission(runtime.BlockGasLimit))
	if err != nil {
		return nil, err
	}
	return &SequentialExecutor{core: core}, nil
}

func (e *SequentialExecutor) Run(ctx context.Context) (RunResult, error) {
	txCount := e.core.txCount()
	if txCount == 0 {
		return RunResult{}, nil
	}

	receipts := make(types.Receipts, txCount)
	firstExecutionTimes := make([]time.Duration, txCount)
	blockStart := time.Now()
	workerCtx := WithWorkerID(ctx, 0)

	for i := 0; i < txCount; i++ {
		if err := ctx.Err(); err != nil {
			return RunResult{}, err
		}

		start := time.Now()
		data, err := e.core.executeTx(workerCtx, 0, i, parallel.ERROR_VERSION)
		if err != nil {
			return RunResult{}, &TxIndexedError{Index: i, Err: err}
		}
		firstExecutionTimes[i] = time.Since(start)
		commitVersion := uint64(i)<<32 | uint64(1) // workerID=0, nonce=1 for sequential execution
		result, err := e.core.commitTx(i, data, commitVersion, 0)
		e.core.releaseExecutionData(data)
		if err != nil {
			return RunResult{}, &TxIndexedError{Index: i, Err: err}
		}
		if result.Err != nil {
			return RunResult{}, &TxIndexedError{Index: i, Err: result.Err}
		}
		receipts[i] = result.Receipt
	}

	if err := e.core.writeBack(); err != nil {
		return RunResult{}, err
	}
	return RunResult{
		Receipts:            receipts,
		FirstExecutionTimes: firstExecutionTimes,
		FirstExecFinish:     time.Since(blockStart),
		ReexecutionTimes:    make([]time.Duration, txCount),
		ReexecCounts:        make([]int64, txCount),
	}, nil
}

var _ Executor = (*SequentialExecutor)(nil)
