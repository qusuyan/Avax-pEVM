package blockexecutor

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/core/types"
)

const (
	slotIdle uint64 = iota
	slotReady
	slotClaimed
	slotCommitted
)

type slotDurations struct {
	firstExecution       time.Duration
	firstExecutionFinish time.Duration
	readSetValidation    time.Duration
	reExecution          time.Duration
	writeSetCommit       time.Duration
	// lastExecutionDuration is the duration of the final (committed) execution of
	// this tx. Overwritten on every execution so the last one written — the final
	// execution — survives.
	lastExecutionDuration  time.Duration
	reExecCount            int64
	firstExecutionRatio    float64
	readSetValidationRatio float64
	reExecutionRatio       float64
	writeSetCommitRatio    float64
	_                      [5]time.Duration // padding to avoid false sharing
}

// SequentialValidateExecutor implements:
// 1) shared worker pool for execute+validate tasks
// 2) validation priority over execution
// 3) strictly sequential validation/commit by tx index
// 4) direct re-execute+commit on validation failure
type SequentialValidateExecutor struct {
	cfg      Config
	core     *executorCore
	slotMeta []slotMeta
	slotData []slotData
}

func newSequentialValidateExecutor(cfg Config, runtimeCfg *Runtime) (*SequentialValidateExecutor, error) {
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	core, err := newExecutorCore(runtimeCfg, workers, newSharedGasAdmission(runtimeCfg.BlockGasLimit))
	if err != nil {
		return nil, err
	}
	return &SequentialValidateExecutor{
		cfg:      cfg,
		core:     core,
		slotMeta: make([]slotMeta, core.txCount()),
		slotData: make([]slotData, core.txCount()),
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
		totalWorkerNanos     atomic.Int64
	)

	receipts := make(types.Receipts, txCount)
	durations := make([]slotDurations, txCount)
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
		workerStart := time.Now()
		defer wg.Done()
		defer func() { totalWorkerNanos.Add(int64(time.Since(workerStart))) }()
		workerCtx := WithWorkerID(ctx, workerID)
		for {
			if stop.Load() {
				return
			}
			if err := ctx.Err(); err != nil {
				storeErr(err)
				return
			}
			nextToValidate := int(nextValidateToCommit.Load())
			if nextToValidate >= txCount {
				return
			}

			if e.slotMeta[nextToValidate].state.CompareAndSwap(slotReady, slotClaimed) {
				data := e.slotData[nextToValidate].data.Load()
				commitVersion := uint64(nextToValidate)<<32 | uint64(1) // low bits reserve a fixed non-zero commit slot for validation
				valid, err := e.core.validateTx(workerCtx, nextToValidate, data, workerID, parallel.ObjectVersion(commitVersion))
				if err != nil {
					storeErr(&TxIndexedError{Index: nextToValidate, Err: err})
					return
				}
				if valid {
					result, err := e.core.commitTx(nextToValidate, data, commitVersion, workerID)
					e.slotData[nextToValidate].data.Store(nil)
					e.slotMeta[nextToValidate].state.Store(slotIdle)
					e.core.releaseExecutionData(data)
					if err != nil {
						storeErr(&TxIndexedError{Index: nextToValidate, Err: err})
						return
					}
					if result.Err != nil {
						storeErr(&TxIndexedError{Index: nextToValidate, Err: result.Err})
						return
					}
					receipts[nextToValidate] = result.Receipt
				} else {
					start := time.Now()
					reexecData, err := e.core.executeTx(workerCtx, workerID, nextToValidate, parallel.ERROR_VERSION)
					if err != nil {
						storeErr(&TxIndexedError{Index: nextToValidate, Err: err})
						return
					}
					old := e.slotData[nextToValidate].data.Swap(reexecData)
					e.core.releaseExecutionData(old)
					durations[nextToValidate].reExecution = time.Since(start)
					durations[nextToValidate].lastExecutionDuration = durations[nextToValidate].reExecution
					durations[nextToValidate].reExecCount = 1
					result, err := e.core.commitTx(nextToValidate, reexecData, commitVersion, workerID)
					e.slotData[nextToValidate].data.Store(nil)
					e.slotMeta[nextToValidate].state.Store(slotIdle)
					e.core.releaseExecutionData(reexecData)
					if err != nil {
						storeErr(&TxIndexedError{Index: nextToValidate, Err: err})
						return
					}
					if result.Err != nil {
						storeErr(&TxIndexedError{Index: nextToValidate, Err: result.Err})
						return
					}
					receipts[nextToValidate] = result.Receipt
				}
				nextValidateToCommit.Add(1)
				continue
			}

			if nextExecToIssue.Load() >= uint64(txCount) {
				return
			}
			i := int(nextExecToIssue.Add(1) - 1)
			if i >= txCount {
				return
			}
			start := time.Now()
			data, err := e.core.executeTx(workerCtx, workerID, i, parallel.ERROR_VERSION)
			if err != nil {
				storeErr(&TxIndexedError{Index: i, Err: err})
				return
			}
			durations[i].firstExecution = time.Since(start)
			durations[i].firstExecutionFinish = time.Since(blockStart)
			durations[i].lastExecutionDuration = durations[i].firstExecution
			e.slotData[i].data.Store(data)
			e.slotMeta[i].state.Store(slotReady)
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
	firstExecutionTimes := make([]time.Duration, txCount)
	firstExecFinish := time.Duration(0)
	reexecutionTimes := make([]time.Duration, txCount)
	reexecCounts := make([]int64, txCount)
	lastExecTimes := make([]time.Duration, txCount)
	for i := 0; i < txCount; i++ {
		firstExecutionTimes[i] = durations[i].firstExecution
		if durations[i].firstExecutionFinish > firstExecFinish {
			firstExecFinish = durations[i].firstExecutionFinish
		}
		reexecutionTimes[i] = durations[i].reExecution
		reexecCounts[i] = durations[i].reExecCount
		lastExecTimes[i] = durations[i].lastExecutionDuration
	}
	return RunResult{
		Receipts:            receipts,
		FirstExecutionTimes: firstExecutionTimes,
		FirstExecFinish:     firstExecFinish,
		ReexecutionTimes:    reexecutionTimes,
		ReexecCounts:        reexecCounts,
		LastExecutionTimes:  lastExecTimes,
		TotalWorkerRunTime:  time.Duration(totalWorkerNanos.Load()),
	}, nil
}

var _ Executor = (*SequentialValidateExecutor)(nil)
