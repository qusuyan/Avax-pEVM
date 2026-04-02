package blockexecutor

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ava-labs/libevm/core/types"
)

const (
	slotIdle uint32 = iota
	slotReady
	slotClaimed
)

// SequentialValidateExecutor implements:
// 1) shared worker pool for execute+validate tasks
// 2) validation priority over execution
// 3) strictly sequential validation/commit by tx index
// 4) direct re-execute+commit on validation failure
type SequentialValidateExecutor struct {
	cfg    Config
	driver Driver
}

func NewSequentialValidateExecutor(cfg Config, driver Driver) *SequentialValidateExecutor {
	return &SequentialValidateExecutor{
		cfg:    cfg,
		driver: driver,
	}
}

func (e *SequentialValidateExecutor) Run(ctx context.Context) (RunResult, error) {
	d := e.driver
	txCount := d.TxCount()
	if txCount == 0 {
		return RunResult{}, nil
	}
	workers := e.cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}

	var (
		nextExecToIssue      atomic.Uint64
		nextValidateToCommit atomic.Uint64
		runErr               atomic.Pointer[error]
		stop                 atomic.Bool
		wg                   sync.WaitGroup
	)

	slots := make([]atomic.Uint32, txCount)
	receipts := make(types.Receipts, txCount)
	firstExecutionTimes := make([]time.Duration, txCount)
	firstExecutionFinish := make([]time.Duration, workers)
	reexecutionTimes := make([]time.Duration, txCount)
	reexecCounts := make([]int64, txCount)
	blockStart := time.Now()

	storeErr := func(err error) {
		if err == nil {
			return
		}
		errCopy := err
		runErr.CompareAndSwap(nil, &errCopy)
		stop.Store(true)
	}

	worker := func(workerID int) {
		defer wg.Done()
		workerCtx := WithWorkerID(ctx, workerID)
		for {
			if stop.Load() {
				return
			}
			if err := ctx.Err(); err != nil {
				storeErr(err)
				return
			}
			committed := int(nextValidateToCommit.Load())
			if committed >= txCount {
				return
			}

			// Always prioritize validation.
			if slots[committed].CompareAndSwap(slotReady, slotClaimed) {
				valid, err := d.Validate(workerCtx, committed)
				if err != nil {
					storeErr(&TxIndexedError{Index: committed, Err: err})
					return
				}

				if valid {
					result, err := d.Commit(committed)
					if err != nil {
						storeErr(&TxIndexedError{Index: committed, Err: err})
						return
					}
					if result.Err != nil {
						storeErr(&TxIndexedError{Index: committed, Err: result.Err})
						return
					}
					receipts[committed] = result.Receipt
				} else {
					start := time.Now()
					if err := d.Execute(workerCtx, committed, 2); err != nil {
						storeErr(&TxIndexedError{Index: committed, Err: err})
						return
					}
					duration := time.Since(start)
					reexecutionTimes[committed] = duration
					reexecCounts[committed] = 1
					result, err := d.Commit(committed)
					if err != nil {
						storeErr(&TxIndexedError{Index: committed, Err: err})
						return
					}
					if result.Err != nil {
						storeErr(&TxIndexedError{Index: committed, Err: result.Err})
						return
					}
					receipts[committed] = result.Receipt
				}
				nextValidateToCommit.Add(1)
				continue
			}

			// No validation task available - try to claim an execution task.
			if nextExecToIssue.Load() >= uint64(txCount) {
				runtime.Gosched()
				continue
			}
			i := int(nextExecToIssue.Add(1) - 1)
			if i >= txCount {
				runtime.Gosched()
				continue
			}
			start := time.Now()
			if err := d.Execute(workerCtx, i, 1); err != nil {
				storeErr(&TxIndexedError{Index: i, Err: err})
				return
			}
			firstExecutionTimes[i] = time.Since(start)
			firstExecutionFinish[workerID] = time.Since(blockStart)
			slots[i].Store(slotReady)
		}
	}

	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go worker(i)
	}
	wg.Wait()

	if err := runErr.Load(); err != nil {
		return RunResult{}, *err
	}
	if got := int(nextValidateToCommit.Load()); got != txCount {
		return RunResult{}, fmt.Errorf("executor ended before all txs committed: committed=%d total=%d", got, txCount)
	}
	if err := d.WriteBack(); err != nil {
		return RunResult{}, err
	}
	return RunResult{
		Receipts:            receipts,
		FirstExecutionTimes: firstExecutionTimes,
		FirstExecFinish:     slices.Max(firstExecutionFinish),
		ReexecutionTimes:    reexecutionTimes,
		ReexecCounts:        reexecCounts,
	}, nil
}

var _ Executor = (*SequentialValidateExecutor)(nil)
