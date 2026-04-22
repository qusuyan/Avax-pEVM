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

const deterministicVersionIndexShift = 16
const deterministicVersionIndexLimit = 1 << deterministicVersionIndexShift

func startVersionForWorkerGas(workerGas uint64) parallel.ObjectVersion {
	return parallel.ObjectVersion(workerGas << deterministicVersionIndexShift)
}

func commitVersionForWorkerGas(workerGas uint64, txIndex int) parallel.ObjectVersion {
	return parallel.ObjectVersion(workerGas<<deterministicVersionIndexShift | uint64(txIndex+1))
}

func workerPositionForGas(workerGas uint64, workerID int) uint64 {
	return workerGas<<deterministicVersionIndexShift | uint64(workerID)
}

type deterministicTask uint8

const (
	deterministicTaskNone deterministicTask = iota
	deterministicTaskExecute
	deterministicTaskValidate
)

type deterministicClaim struct {
	task         deterministicTask
	txIndex      int
	startVersion parallel.ObjectVersion
	data         *txExecutionData
}

// DeterministicExecutor implements the deterministic MVCC scheduler described
// in the design doc. It keeps the existing sequential-validation executor
// intact as a separate research path.
type DeterministicExecutor struct {
	cfg        Config
	core       *executorCore
	txMeta     []slotMeta
	txExecData []slotData
}

func newDeterministicExecutor(cfg Config, runtimeCfg *Runtime) (*DeterministicExecutor, error) {
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers >= deterministicVersionIndexLimit {
		return nil, fmt.Errorf("worker count %d exceeds deterministic packing limit %d", workers, deterministicVersionIndexLimit)
	}
	if len(runtimeCfg.Txs) >= deterministicVersionIndexLimit {
		return nil, fmt.Errorf("tx count %d exceeds deterministic packing limit %d", len(runtimeCfg.Txs), deterministicVersionIndexLimit)
	}
	core, err := newExecutorCore(runtimeCfg, workers, newPerWorkerGasAdmission(workers, runtimeCfg.BlockGasLimit))
	if err != nil {
		return nil, err
	}
	return &DeterministicExecutor{
		cfg:        cfg,
		core:       core,
		txMeta:     make([]slotMeta, core.txCount()),
		txExecData: make([]slotData, core.txCount()),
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
		nextExecToIssue atomic.Uint64
		runErr          atomic.Pointer[error]
		stop            atomic.Bool
		wg              sync.WaitGroup
		workerDone      = make([]atomic.Bool, workers)
	)

	receipts := make(types.Receipts, txCount)
	durations := make([]slotDurations, txCount)
	blockStart := time.Now()

	storeErr := func(err error) {
		if err == nil {
			return
		}
		// After the first fatal error we only preserve that triggering error and
		// signal all workers to stop. The executor does not try to keep
		// speculative slot state meaningful after failure, as long as shutdown is
		// coordinated and the original error is returned.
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
		previousTask := deterministicTaskNone
		previousTx := -1

		for {
			claim, err := e.acquireNextTask(ctx, workerID, previousTask, previousTx, &stop, &nextExecToIssue, workerDone)
			if err != nil {
				storeErr(err)
				return
			}
			switch claim.task {
			case deterministicTaskNone:
				return
			case deterministicTaskValidate:
				err := e.runValidationTask(workerCtx, workerID, claim.txIndex, claim.data, receipts, durations)
				if err != nil {
					storeErr(err)
					return
				}
				previousTask = deterministicTaskValidate
				previousTx = claim.txIndex
			case deterministicTaskExecute:
				err := e.runExecutionTask(workerCtx, workerID, claim.txIndex, claim.startVersion, durations, blockStart)
				if err != nil {
					storeErr(err)
					return
				}
				previousTask = deterministicTaskExecute
				previousTx = claim.txIndex
			}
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
	committed := 0
	for i := 0; i < txCount; i++ {
		if e.txMeta[i].state.Load() == slotCommitted {
			committed++
		}
	}
	if committed != txCount {
		return RunResult{}, fmt.Errorf("executor ended before all txs committed: committed=%d total=%d", committed, txCount)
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

func (e *DeterministicExecutor) acquireNextTask(
	ctx context.Context,
	workerID int,
	previousTask deterministicTask,
	previousTx int,
	stop *atomic.Bool,
	nextExecToIssue *atomic.Uint64,
	workerDone []atomic.Bool,
) (deterministicClaim, error) {
	selfGas, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return deterministicClaim{}, err
	}
	currentPosition := workerPositionForGas(selfGas, workerID)

	for {
		if stop.Load() {
			return deterministicClaim{task: deterministicTaskNone}, nil
		}
		if err := ctx.Err(); err != nil {
			return deterministicClaim{}, err
		}

		validateTx, shouldValidate, err := e.nextValidationCandidateForWorker(currentPosition, previousTask, previousTx)
		if err != nil {
			return deterministicClaim{}, err
		}
		if shouldValidate {
			// Validation is claimed directly from the ready slot so ownership is
			// decided by the lock-free state transition, not by a separate queue.
			data, claimed, err := e.tryClaimValidationTask(validateTx)
			if err != nil {
				return deterministicClaim{}, err
			}
			if claimed {
				return deterministicClaim{task: deterministicTaskValidate, txIndex: validateTx, data: data}, nil
			}
			runtime.Gosched()
			continue
		}

		ok, err := e.isLeastGasWorker(workerID, selfGas, workerDone)
		if err != nil {
			return deterministicClaim{}, err
		}
		if ok {
			// Re-check validation after winning the least-gas race so we do not
			// miss a validation that became eligible between the first probe and
			// the final execution claim.
			validateTx, shouldValidate, err := e.nextValidationCandidateForWorker(currentPosition, previousTask, previousTx)
			if err != nil {
				return deterministicClaim{}, err
			}
			if shouldValidate {
				data, claimed, err := e.tryClaimValidationTask(validateTx)
				if err != nil {
					return deterministicClaim{}, err
				}
				if claimed {
					return deterministicClaim{task: deterministicTaskValidate, txIndex: validateTx, data: data}, nil
				}
				runtime.Gosched()
				continue
			}
			issued, startVersion, claimed, err := e.tryClaimExecutionTask(selfGas, nextExecToIssue)
			if err != nil {
				return deterministicClaim{}, err
			}
			if claimed {
				return deterministicClaim{task: deterministicTaskExecute, txIndex: issued, startVersion: startVersion}, nil
			}
			return deterministicClaim{task: deterministicTaskNone}, nil
		}
		runtime.Gosched()
	}
}

// nextValidationCandidateForWorker reports whether the current worker may
// continue directly into one specific validation task implied by its previous
// task context.
func (e *DeterministicExecutor) nextValidationCandidateForWorker(currentPosition uint64, previousTask deterministicTask, previousTx int) (int, bool, error) {
	switch previousTask {
	case deterministicTaskExecute:
		// After executing tx i, the same worker may validate i once tx i-1 has
		// committed at an earlier packed worker position.
		ok, err := e.predecessorCommittedBefore(previousTx, currentPosition)
		return previousTx, ok, err
	case deterministicTaskValidate:
		nextTxIndex := previousTx + 1
		// After validating tx i, the same worker may validate i+1 once i+1 has
		// already finished execution at an earlier packed worker position.
		ok, err := e.successorReadyBefore(nextTxIndex, currentPosition)
		return nextTxIndex, ok, err
	default:
		return -1, false, nil
	}
}

// isLeastGasWorker reports whether this worker currently wins the deterministic
// least-gas tie-break among workers that have not exited.
func (e *DeterministicExecutor) isLeastGasWorker(workerID int, selfGas uint64, workerDone []atomic.Bool) (bool, error) {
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

func (e *DeterministicExecutor) predecessorCommittedBefore(txIndex int, workerPosition uint64) (bool, error) {
	if txIndex < 0 || txIndex >= e.core.txCount() {
		return false, fmt.Errorf("tx index %d out of range", txIndex)
	}
	if txIndex == 0 {
		return true, nil
	}
	if e.txMeta[txIndex-1].state.Load() != slotCommitted {
		return false, nil
	}
	return e.txMeta[txIndex-1].commitCompletionPos.Load() <= workerPosition, nil
}

func (e *DeterministicExecutor) successorReadyBefore(txIndex int, workerPosition uint64) (bool, error) {
	if txIndex < 0 || txIndex >= e.core.txCount() {
		return false, nil
	}
	if e.txMeta[txIndex].state.Load() != slotReady {
		return false, nil
	}
	return e.txMeta[txIndex].execCompletionPos.Load() <= workerPosition, nil
}

func (e *DeterministicExecutor) tryClaimExecutionTask(
	workerGas uint64,
	nextExecToIssue *atomic.Uint64,
) (int, parallel.ObjectVersion, bool, error) {
	issued := int(nextExecToIssue.Add(1) - 1)
	if issued >= e.core.txCount() {
		return -1, 0, false, nil
	}
	startVersion := startVersionForWorkerGas(workerGas)
	return issued, startVersion, true, nil
}

func (e *DeterministicExecutor) tryClaimValidationTask(txIndex int) (*txExecutionData, bool, error) {
	if txIndex < 0 || txIndex >= e.core.txCount() {
		return nil, false, nil
	}
	if !e.txMeta[txIndex].state.CompareAndSwap(slotReady, slotClaimed) {
		return nil, false, nil
	}
	data := e.txExecData[txIndex].data.Load()
	if data == nil {
		e.txMeta[txIndex].state.Store(slotReady)
		return nil, false, fmt.Errorf("tx %d ready without execution data", txIndex)
	}
	return data, true, nil
}

func (e *DeterministicExecutor) runExecutionTask(
	ctx context.Context,
	workerID int,
	txIndex int,
	startVersion parallel.ObjectVersion,
	durations []slotDurations,
	blockStart time.Time,
) error {
	start := time.Now()
	data, err := e.core.executeTx(ctx, workerID, txIndex, startVersion)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	durations[txIndex].firstExecution = time.Since(start)
	durations[txIndex].firstExecutionFinish = time.Since(blockStart)

	// Publish both the execution boundary and execution data before marking the
	// transaction ready so peers never observe slotReady with partial state.
	workerGas, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		e.core.releaseExecutionData(data)
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	e.txMeta[txIndex].execCompletionPos.Store(workerPositionForGas(workerGas, workerID))
	e.txExecData[txIndex].data.Store(data)
	e.txMeta[txIndex].state.Store(slotReady)
	return nil
}

func (e *DeterministicExecutor) runValidationTask(
	ctx context.Context,
	workerID int,
	txIndex int,
	data *txExecutionData,
	receipts types.Receipts,
	durations []slotDurations,
) error {
	workerGas, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	validateVersion := commitVersionForWorkerGas(workerGas, txIndex)
	valid, err := e.core.validateTx(ctx, txIndex, data, workerID, validateVersion)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	if !valid {
		start := time.Now()
		// reexecution without resampling read version - since there will not be any concurrent writes
		reexecData, err := e.core.executeTx(ctx, workerID, txIndex, validateVersion)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		old := e.txExecData[txIndex].data.Swap(reexecData)
		e.core.releaseExecutionData(old)
		data = reexecData
		durations[txIndex].reExecution = time.Since(start)
		durations[txIndex].reExecCount++
	}

	// Re-sample after validation to incorporate any gas charged during
	// ValidateReadSet before computing the final commit version.
	workerGas, err = e.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	commitVersion := commitVersionForWorkerGas(workerGas, txIndex)
	result, err := e.core.commitTx(txIndex, data, commitVersion, workerID)
	e.txExecData[txIndex].data.Store(nil)
	e.core.releaseExecutionData(data)
	if err != nil {
		e.txMeta[txIndex].state.Store(slotReady)
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	if result.Err != nil {
		e.txMeta[txIndex].state.Store(slotReady)
		return &TxIndexedError{Index: txIndex, Err: result.Err}
	}
	// Re-sample after commit to incorporate gas charged during ApplyWriteSet,
	// AddLogs, and AddPreimages, so successors see the correct commit boundary.
	workerGas, err = e.core.workerGasConsumed(workerID)
	if err != nil {
		e.txMeta[txIndex].state.Store(slotCommitted)
		receipts[txIndex] = result.Receipt
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	// Publish the commit boundary before exposing the committed state so
	// successors never observe slotCommitted without its ordering metadata.
	e.txMeta[txIndex].commitCompletionPos.Store(workerPositionForGas(workerGas, workerID))
	e.txMeta[txIndex].state.Store(slotCommitted)
	receipts[txIndex] = result.Receipt
	return nil
}

var _ Executor = (*DeterministicExecutor)(nil)
