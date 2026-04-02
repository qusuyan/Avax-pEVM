package blockexecutor

import (
	"context"
	"time"

	"github.com/ava-labs/libevm/core/types"
)

// SequentialExecutor executes transactions in strict tx-index order.
// It shares the same Driver contract as parallel executors so state_processor
// can switch executor implementations without changing driver logic.
type SequentialExecutor struct {
	driver Driver
}

func NewSequentialExecutor(driver Driver) *SequentialExecutor {
	return &SequentialExecutor{driver: driver}
}

func (e *SequentialExecutor) Run(ctx context.Context) (RunResult, error) {
	d := e.driver
	txCount := d.TxCount()
	if txCount == 0 {
		return RunResult{}, nil
	}

	receipts := make(types.Receipts, txCount)
	workerCtx := WithWorkerID(ctx, 0)
	firstExecutionTimes := make([]time.Duration, txCount)
	blockStart := time.Now()

	for i := 0; i < txCount; i++ {
		if err := ctx.Err(); err != nil {
			return RunResult{}, err
		}

		start := time.Now()
		if err := d.Execute(workerCtx, i, 1); err != nil {
			return RunResult{}, &TxIndexedError{Index: i, Err: err}
		}
		firstExecutionTimes[i] = time.Since(start)
		result, err := d.Commit(i)
		if err != nil {
			return RunResult{}, &TxIndexedError{Index: i, Err: err}
		}
		if result.Err != nil {
			return RunResult{}, &TxIndexedError{Index: i, Err: result.Err}
		}
		receipts[i] = result.Receipt
	}
	if err := d.WriteBack(); err != nil {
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
