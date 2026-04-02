package blockexecutor

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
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
	cfg   Config
	core  *executorCore
	slots []txExecutionSlot
}

func NewSequentialValidateExecutor(cfg Config, runtimeCfg *Runtime) (*SequentialValidateExecutor, error) {
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	core, err := newExecutorCore(runtimeCfg, workers)
	if err != nil {
		return nil, err
	}
	return &SequentialValidateExecutor{
		cfg:   cfg,
		core:  core,
		slots: make([]txExecutionSlot, core.txCount()),
	}, nil
}

func (e *SequentialValidateExecutor) Run(ctx context.Context) (RunResult, error) {
	txCount := e.core.txCount()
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

			if e.slots[committed].state.CompareAndSwap(slotReady, slotClaimed) {
				data := e.slots[committed].data.Load()
				valid, err := e.core.validateTx(workerCtx, committed, data, workerID)
				if err != nil {
					storeErr(&TxIndexedError{Index: committed, Err: err})
					return
				}
				commitVersion := uint64(committed)<<32 | uint64(1) // nonce=TxnID+1 for parallel execution
				if valid {
					result, err := e.core.commitTx(committed, data, commitVersion)
					e.slots[committed].data.Store(nil)
					e.slots[committed].state.Store(slotIdle)
					e.core.releaseExecutionData(data)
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
					reexecData, err := e.core.executeTx(workerCtx, workerID, committed, parallel.ERROR_VERSION)
					if err != nil {
						storeErr(&TxIndexedError{Index: committed, Err: err})
						return
					}
					old := e.slots[committed].data.Swap(reexecData)
					e.core.releaseExecutionData(old)
					reexecutionTimes[committed] = time.Since(start)
					reexecCounts[committed] = 1
					result, err := e.core.commitTx(committed, reexecData, commitVersion)
					e.slots[committed].data.Store(nil)
					e.slots[committed].state.Store(slotIdle)
					e.core.releaseExecutionData(reexecData)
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
			data, err := e.core.executeTx(workerCtx, workerID, i, parallel.ERROR_VERSION)
			if err != nil {
				storeErr(&TxIndexedError{Index: i, Err: err})
				return
			}
			e.slots[i].data.Store(data)
			e.slots[i].state.Store(slotReady)
			firstExecutionTimes[i] = time.Since(start)
			firstExecutionFinish[workerID] = time.Since(blockStart)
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
	if err := e.core.writeBack(); err != nil {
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
