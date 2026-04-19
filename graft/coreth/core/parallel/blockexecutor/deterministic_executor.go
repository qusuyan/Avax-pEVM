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

const deterministicVersionIndexShift = 32

func startVersionForWorkerGas(workerGas uint64) parallel.ObjectVersion {
	return parallel.ObjectVersion(workerGas << deterministicVersionIndexShift)
}

func commitVersionForWorkerGas(workerGas uint64, txIndex int) parallel.ObjectVersion {
	return parallel.ObjectVersion(workerGas<<deterministicVersionIndexShift | uint64(txIndex+1))
}

func workerGasFromVersion(version parallel.ObjectVersion) uint64 {
	return uint64(version) >> deterministicVersionIndexShift
}

// DeterministicExecutor implements the deterministic MVCC scheduler described
// in the design doc. It keeps the existing sequential-validation executor
// intact as a separate research path.
type DeterministicExecutor struct {
	cfg         Config
	core        *executorCore
	txExecState []slotState
	txExecData  []slotData
}

func newDeterministicExecutor(cfg Config, runtimeCfg *Runtime) (*DeterministicExecutor, error) {
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	core, err := newExecutorCore(runtimeCfg, workers, newPerWorkerGasAdmission(workers, runtimeCfg.BlockGasLimit))
	if err != nil {
		return nil, err
	}
	return &DeterministicExecutor{
		cfg:         cfg,
		core:        core,
		txExecState: make([]slotState, core.txCount()),
		txExecData:  make([]slotData, core.txCount()),
	}, nil
}

func (e *DeterministicExecutor) Run(ctx context.Context) (RunResult, error) {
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
		workerDone           = make([]atomic.Bool, workers)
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
		defer wg.Done()
		defer func() {
			workerDone[workerID].Store(true)
		}()
		workerCtx := WithWorkerID(ctx, workerID)
		for {
			ok, err := e.waitForWorkerTurn(ctx, workerID, &stop, &nextValidateToCommit, workerDone)
			if err != nil {
				storeErr(err)
				return
			}
			if !ok {
				return
			}
			issued, startVersion, err := e.claimExecutionTask(workerID, &nextExecToIssue)
			if err != nil {
				storeErr(err)
				return
			}
			if issued < 0 {
				return
			}
			start := time.Now()
			data, err := e.core.executeTx(workerCtx, workerID, issued, startVersion)
			if err != nil {
				storeErr(&TxIndexedError{Index: issued, Err: err})
				return
			}
			durations[issued].firstExecution = time.Since(start)
			durations[issued].firstExecutionFinish = time.Since(blockStart)
			e.txExecData[issued].data.Store(data)

			if nextValidateToCommit.Load() == uint64(issued) {
				if err := e.runValidationChain(workerCtx, workerID, issued, data, &stop, &nextValidateToCommit, workerDone, receipts, durations); err != nil {
					storeErr(err)
					return
				}
				continue
			}
			e.txExecState[issued].state.Store(slotReady)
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
	for i := 0; i < txCount; i++ {
		firstExecutionTimes[i] = durations[i].firstExecution
		if durations[i].firstExecutionFinish > firstExecFinish {
			firstExecFinish = durations[i].firstExecutionFinish
		}
		reexecutionTimes[i] = durations[i].reExecution
		reexecCounts[i] = durations[i].reExecCount
	}
	return RunResult{
		Receipts:            receipts,
		FirstExecutionTimes: firstExecutionTimes,
		FirstExecFinish:     firstExecFinish,
		ReexecutionTimes:    reexecutionTimes,
		ReexecCounts:        reexecCounts,
	}, nil
}

func (e *DeterministicExecutor) waitForWorkerTurn(ctx context.Context, workerID int, stop *atomic.Bool, nextValidateToCommit *atomic.Uint64, workerDone []atomic.Bool) (bool, error) {
	for {
		if stop.Load() {
			return false, nil
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if int(nextValidateToCommit.Load()) >= e.core.txCount() {
			return false, nil
		}
		ok, err := e.workerCanSchedule(workerID, workerDone)
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
		runtime.Gosched()
	}
}

func (e *DeterministicExecutor) waitForValidationTurn(ctx context.Context, workerID int, stop *atomic.Bool, workerDone []atomic.Bool) (bool, error) {
	for {
		if stop.Load() {
			return false, nil
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		ok, err := e.workerCanSchedule(workerID, workerDone)
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
		runtime.Gosched()
	}
}

func (e *DeterministicExecutor) workerCanSchedule(workerID int, workerDone []atomic.Bool) (bool, error) {
	selfGas, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return false, err
	}
	for otherID := 0; otherID < e.core.workerCount(); otherID++ {
		if otherID == workerID {
			continue
		}
		if otherID < len(workerDone) && workerDone[otherID].Load() {
			continue
		}
		otherGas, err := e.core.workerGasConsumed(otherID)
		if err != nil {
			return false, err
		}
		if otherGas < selfGas || (otherGas == selfGas && otherID < workerID) {
			return false, nil
		}
	}
	return true, nil
}

func (e *DeterministicExecutor) claimExecutionTask(
	workerID int,
	nextExecToIssue *atomic.Uint64,
) (int, uint64, error) {
	issued := int(nextExecToIssue.Add(1) - 1)
	if issued >= e.core.txCount() {
		return -1, 0, nil
	}
	workerGas, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return -1, 0, err
	}
	startVersion := startVersionForWorkerGas(workerGas)
	return issued, startVersion, nil
}

func (e *DeterministicExecutor) runValidationChain(
	ctx context.Context,
	workerID int,
	txIndex int,
	data *txExecutionData,
	stop *atomic.Bool,
	nextValidateToCommit *atomic.Uint64,
	workerDone []atomic.Bool,
	receipts types.Receipts,
	durations []slotDurations,
) error {
	for {
		workerGas, err := e.core.workerGasConsumed(workerID)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		commitVersion := commitVersionForWorkerGas(workerGas, txIndex)
		valid, err := e.core.validateTx(ctx, txIndex, data, workerID, commitVersion)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		if !valid {
			start := time.Now()
			reexecData, err := e.core.executeTx(ctx, workerID, txIndex, commitVersion)
			if err != nil {
				return &TxIndexedError{Index: txIndex, Err: err}
			}
			old := e.txExecData[txIndex].data.Swap(reexecData)
			e.core.releaseExecutionData(old)
			data = reexecData
			durations[txIndex].reExecution = time.Since(start)
			durations[txIndex].reExecCount++
			workerGas, err = e.core.workerGasConsumed(workerID)
			if err != nil {
				return &TxIndexedError{Index: txIndex, Err: err}
			}
			commitVersion = commitVersionForWorkerGas(workerGas, txIndex)
		}
		ok, err := e.waitForValidationTurn(ctx, workerID, stop, workerDone)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		result, err := e.core.commitTx(txIndex, data, commitVersion)
		e.txExecData[txIndex].data.Store(nil)
		e.txExecState[txIndex].state.Store(slotIdle)
		e.core.releaseExecutionData(data)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		if result.Err != nil {
			return &TxIndexedError{Index: txIndex, Err: result.Err}
		}
		receipts[txIndex] = result.Receipt
		nextTxIndex := txIndex + 1
		if nextTxIndex >= e.core.txCount() {
			nextValidateToCommit.Store(uint64(nextTxIndex))
			return nil
		}
		nextValidateToCommit.Store(uint64(nextTxIndex))
		if !e.txExecState[nextTxIndex].state.CompareAndSwap(slotReady, slotClaimed) {
			return nil
		}
		txIndex = nextTxIndex
		data = e.txExecData[txIndex].data.Load()
	}
}

var _ Executor = (*DeterministicExecutor)(nil)
