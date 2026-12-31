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
	ethparams "github.com/ava-labs/libevm/params"
)

// Versions and worker positions pack a gas time above a 16-bit low field, so
// they order by gas time first. The low field holds txIndex+1 in a commit
// version and the worker ID in a position, which bounds both the transaction
// count and the worker count by deterministicVersionIndexLimit.
const deterministicVersionIndexShift = 16
const deterministicVersionIndexLimit = 1 << deterministicVersionIndexShift

// startVersionForWorkerGas returns (workerGas, 0), the snapshot of an
// execution that starts at gas time workerGas. A read returns the newest entry
// strictly below its snapshot, and every commit version has a nonzero low
// field, so the execution sees the writes committed at earlier gas times and
// none of those committed at workerGas itself.
func startVersionForWorkerGas(workerGas uint64) parallel.ObjectVersion {
	return parallel.ObjectVersion(workerGas << deterministicVersionIndexShift)
}

// commitVersionForWorkerGas returns (workerGas, txIndex+1). It is the version
// under which transaction txIndex publishes its writes, and also the snapshot
// at which its validation and any reexecution read: they see every commit at
// an earlier gas time and the same-gas commits of lower-indexed transactions.
func commitVersionForWorkerGas(workerGas uint64, txIndex int) parallel.ObjectVersion {
	return parallel.ObjectVersion(workerGas<<deterministicVersionIndexShift | uint64(txIndex+1))
}

// workerPositionForGas returns (workerGas, workerID), the position at which a
// worker claims or finishes a task. Positions order by gas time and break ties
// by worker ID, so no two workers share a position.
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
	task    deterministicTask
	txIndex int
}

// DeterministicExecutor is Rota-OCC: the deterministic scheduler (paper §5.4,
// Deterministic Scheduler) instantiated with OCC (paper §5.5, Instantiating
// OCC and BlockSTM) over the MVCC block state. A worker claims an execution
// task only through the least-gas gate (isLeastGasWorker). The validation task
// of transaction i is claimed without the gate, by exactly one of two workers
// (nextValidationCandidateForWorker): the worker that executed i, if the
// validation of i-1 committed at a position no later than its own, or the
// worker that validated i-1, if the execution of i finished at a position no
// later than its own. No two tasks finish at the same position, so once both
// tasks have finished exactly one condition holds, whatever the real-time
// order, and validations run one at a time in transaction order (paper
// Appendix B, "Follow-up validation in Rota-OCC").
//
// The schedule depends on the worker count, so it is deterministic only for a
// fixed Config.Workers; Workers = 0 (GOMAXPROCS) differs across machines.
type DeterministicExecutor struct {
	cfg        Config
	core       *executorCore
	txMeta     []slotMeta
	txExecData []slotData

	// fitCheckedAtClaim is set under per-worker budgets. A worker then checks
	// that a transaction fits its own remaining budget before it executes or
	// reexecutes the transaction (checkFits), and refunds each attempt's
	// stipend inflation as soon as the attempt ends (refundAttempt), so its
	// budget depends only on its own tasks; commit neither checks nor refunds
	// again. Under the shared budget, commits run in transaction order and
	// commitTx applies the block-level check and refund instead.
	fitCheckedAtClaim bool

	// tracer collects per-task gas/time traces when
	// CORETH_PARALLEL_TASK_TRACE_FILE is set; nil otherwise (see
	// task_trace.go). Purely observational: it never touches the worker gas
	// clock or the slot state machine.
	tracer *taskTracer
}

// newDeterministicExecutor builds the deterministic executor. The admission
// factory is injected so the scheduler implementation is shared between the
// per-worker gas variant (`deterministic`) and the shared gas variant
// (`deterministic-shared-gas`); it receives the resolved worker count so a
// per-worker admission can size itself correctly.
func newDeterministicExecutor(cfg Config, runtimeCfg *Runtime, newAdmission func(workers int) gasAdmission) (*DeterministicExecutor, error) {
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
	core, err := newExecutorCore(runtimeCfg, workers, newAdmission(workers))
	if err != nil {
		return nil, err
	}
	_, perWorker := core.gasAdmission.(*perWorkerGasAdmission)
	return &DeterministicExecutor{
		cfg:               cfg,
		core:              core,
		txMeta:            make([]slotMeta, core.txCount()),
		txExecData:        make([]slotData, core.txCount()),
		fitCheckedAtClaim: perWorker,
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
		nextExecToIssue  atomic.Uint64
		runErr           atomic.Pointer[error]
		stop             atomic.Bool
		wg               sync.WaitGroup
		workerDone       = make([]atomic.Bool, workers)
		totalWorkerNanos atomic.Int64
		totalSpinNanos   atomic.Int64
	)

	receipts := make(types.Receipts, txCount)
	durations := make([]slotDurations, txCount)
	blockStart := time.Now()
	e.tracer = newTaskTracerIfEnabled(workers, txCount, func() int64 { return int64(time.Since(blockStart)) })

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
		workerStart := time.Now()
		var spinNanos int64
		defer wg.Done()
		defer func() {
			totalWorkerNanos.Add(int64(time.Since(workerStart)))
			totalSpinNanos.Add(spinNanos)
			workerDone[workerID].Store(true)
		}()
		workerCtx := WithWorkerID(ctx, workerID)
		previousTask := deterministicTaskNone
		previousTx := -1

		for {
			// acquireNextTask does no tx work: its whole duration is the worker
			// waiting for / racing to claim its next task (the runtime.Gosched()
			// busy-wait plus the scheduling probes around it), i.e. spin-wait.
			spinStart := time.Now()
			claim, err := e.acquireNextTask(ctx, workerID, previousTask, previousTx, &stop, &nextExecToIssue, workerDone)
			waitNs := int64(time.Since(spinStart))
			spinNanos += waitNs
			if err != nil {
				storeErr(err)
				return
			}
			switch claim.task {
			case deterministicTaskNone:
				return
			case deterministicTaskValidate:
				err := e.runValidationTask(workerCtx, workerID, claim.txIndex, receipts, durations, blockStart, waitNs)
				if err != nil {
					storeErr(err)
					return
				}
				previousTask = deterministicTaskValidate
				previousTx = claim.txIndex
			case deterministicTaskExecute:
				err := e.runExecutionTask(workerCtx, workerID, claim.txIndex, durations, blockStart, waitNs)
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
	readSetValidationTimes := make([]time.Duration, txCount)
	writeSetCommitTimes := make([]time.Duration, txCount)
	firstExecFinish := time.Duration(0)
	reexecutionTimes := make([]time.Duration, txCount)
	reexecCounts := make([]int64, txCount)
	firstExecutionGasRatios := make([]float64, txCount)
	readSetValidationGasRatios := make([]float64, txCount)
	reexecutionGasRatios := make([]float64, txCount)
	writeSetCommitGasRatios := make([]float64, txCount)
	lastExecTimes := make([]time.Duration, txCount)
	for i := 0; i < txCount; i++ {
		firstExecutionTimes[i] = durations[i].firstExecution
		readSetValidationTimes[i] = durations[i].readSetValidation
		writeSetCommitTimes[i] = durations[i].writeSetCommit
		if durations[i].firstExecutionFinish > firstExecFinish {
			firstExecFinish = durations[i].firstExecutionFinish
		}
		reexecutionTimes[i] = durations[i].reExecution
		reexecCounts[i] = durations[i].reExecCount
		firstExecutionGasRatios[i] = durations[i].firstExecutionRatio
		readSetValidationGasRatios[i] = durations[i].readSetValidationRatio
		reexecutionGasRatios[i] = durations[i].reExecutionRatio
		writeSetCommitGasRatios[i] = durations[i].writeSetCommitRatio
		lastExecTimes[i] = durations[i].lastExecutionDuration
	}
	return RunResult{
		Receipts:                   receipts,
		FirstExecutionTimes:        firstExecutionTimes,
		FirstExecFinish:            firstExecFinish,
		ReexecutionTimes:           reexecutionTimes,
		ReexecCounts:               reexecCounts,
		LastExecutionTimes:         lastExecTimes,
		ReadSetValidationTimes:     readSetValidationTimes,
		WriteSetCommitTimes:        writeSetCommitTimes,
		FirstExecutionGasRatios:    firstExecutionGasRatios,
		ReadSetValidationGasRatios: readSetValidationGasRatios,
		ReexecutionGasRatios:       reexecutionGasRatios,
		WriteSetCommitGasRatios:    writeSetCommitGasRatios,
		TotalWorkerRunTime:         time.Duration(totalWorkerNanos.Load()),
		TotalSpinWaitTime:          time.Duration(totalSpinNanos.Load()),
		TaskTraces:                 e.tracer.merge(),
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
			// The position conditions in nextValidationCandidateForWorker
			// decide which worker owns this validation; the compare-and-swap
			// on the ready slot is only a guard.
			claimed := e.tryClaimValidationTask(validateTx)
			if claimed {
				return deterministicClaim{task: deterministicTaskValidate, txIndex: validateTx}, nil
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
				claimed := e.tryClaimValidationTask(validateTx)
				if claimed {
					return deterministicClaim{task: deterministicTaskValidate, txIndex: validateTx}, nil
				}
				runtime.Gosched()
				continue
			}
			issued, claimed, err := e.tryClaimExecutionTask(workerID, nextExecToIssue)
			if err != nil {
				return deterministicClaim{}, err
			}
			if claimed {
				return deterministicClaim{task: deterministicTaskExecute, txIndex: issued}, nil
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

// tryClaimExecutionTask issues the next transaction to the worker that holds
// the least-gas gate, if the transaction fits the worker's remaining budget
// (checkFits). A transaction that does not fit aborts the block: every other
// worker is at the same or a later gas time and cannot fit it either. The
// gate serializes these claims, so the compare-and-swap below never fails
// unless the gate is broken.
func (e *DeterministicExecutor) tryClaimExecutionTask(
	workerID int,
	nextExecToIssue *atomic.Uint64,
) (int, bool, error) {
	next := nextExecToIssue.Load()
	if next >= uint64(e.core.txCount()) {
		return -1, false, nil
	}
	issued := int(next)
	if err := e.checkFits(workerID, issued); err != nil {
		return -1, false, err
	}
	if !nextExecToIssue.CompareAndSwap(next, next+1) {
		return -1, false, fmt.Errorf("deterministic: concurrent claims of tx %d; the least-gas gate must serialize execution claims", issued)
	}
	return issued, true, nil
}

// checkFits checks, under per-worker budgets, that transaction txIndex fits
// the remaining budget of workerID, which is about to execute or reexecute
// it. As in the EVM's block-level check, the transaction's declared gas limit
// must not exceed the remaining budget. executeTx charges the intrinsic TxGas
// before it sizes the gas pool from the budget, so the check counts TxGas
// too, as the claim check of the deterministic BlockSTM executor does. The
// budget depends only on this worker's own gas, so the outcome does not
// depend on timing. Under the shared budget, commitTx checks instead.
func (e *DeterministicExecutor) checkFits(workerID int, txIndex int) error {
	if !e.fitCheckedAtClaim {
		return nil
	}
	remaining, err := e.core.remainingGas(workerID)
	// perWorkerGasAdmission errors when the worker's net consumption already
	// exceeds its budget, which leaves room for no transaction.
	if err != nil || e.core.txs[txIndex].Gas()+ethparams.TxGas > remaining {
		return &TxIndexedError{Index: txIndex, Err: fmt.Errorf("gas limit reached")}
	}
	return nil
}

// refundAttempt refunds, under per-worker budgets, the stipend inflation of
// an execution attempt on the worker that ran it, as soon as the attempt
// ends, as the deterministic BlockSTM executor does. A later checkFits of
// that worker then sees the same budget however its commits are timed.
func (e *DeterministicExecutor) refundAttempt(workerID int, txIndex int, data *txExecutionData) error {
	if !e.fitCheckedAtClaim {
		return nil
	}
	if err := e.core.refundStipendInflation(workerID, data); err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	return nil
}

func (e *DeterministicExecutor) tryClaimValidationTask(txIndex int) bool {
	if txIndex < 0 || txIndex >= e.core.txCount() {
		return false
	}
	if !e.txMeta[txIndex].state.CompareAndSwap(slotReady, slotClaimed) {
		return false
	}
	return true
}

func (e *DeterministicExecutor) runExecutionTask(
	ctx context.Context,
	workerID int,
	txIndex int,
	durations []slotDurations,
	blockStart time.Time,
	waitNs int64,
) error {
	traceStartNs := int64(0)
	if e.tracer != nil {
		traceStartNs = e.tracer.rel()
	}
	workerGas, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	executionStartGas := workerGas
	startVersion := startVersionForWorkerGas(workerGas)
	start := time.Now()
	data, err := e.core.executeTx(ctx, workerID, txIndex, startVersion)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	if err := e.refundAttempt(workerID, txIndex, data); err != nil {
		e.core.releaseExecutionData(data)
		return err
	}
	executionDuration := time.Since(start)
	durations[txIndex].firstExecution = executionDuration
	durations[txIndex].lastExecutionDuration = executionDuration
	durations[txIndex].firstExecutionFinish = time.Since(blockStart)

	// Publish both the execution boundary and execution data before marking the
	// transaction ready so peers never observe slotReady with partial state.
	workerGas, err = e.core.workerGasConsumed(workerID)
	if err != nil {
		e.core.releaseExecutionData(data)
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	durations[txIndex].firstExecutionRatio = runtimeGasRatio(workerGas-executionStartGas, executionDuration)
	// The trace row is assembled BEFORE the publication stores: once slotReady
	// is visible another worker can validate, commit, and recycle `data` while
	// we would still be reading it. Nothing here touches the slot ordering.
	if e.tracer != nil {
		tr := TaskTrace{
			Kind:     TaskTraceKindExecute,
			TxIndex:  txIndex,
			ClaimGas: executionStartGas,
			EndGas:   workerGas,
			StartNs:  traceStartNs,
			EndNs:    e.tracer.rel(),
			WaitNs:   waitNs,
			Flag:     TaskTraceFlagOK,
			DataLen:  len(e.core.txs[txIndex].Data()),
		}
		if data.exec != nil {
			tr.GasUsed = data.exec.GasUsed
		}
		if bts, ok := data.txState.(blockSTMTxAccessor); ok {
			tr.ReadAccts, tr.ReadObjs, tr.CodeAccts = summarizeReadSet(bts.ReadSet())
			tr.WriteAccts, tr.WriteObjs = summarizeWriteSet(bts.WriteSet())
		}
		e.tracer.add(workerID, tr)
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
	receipts types.Receipts,
	durations []slotDurations,
	blockStart time.Time,
	waitNs int64,
) error {
	traceStartNs := int64(0)
	if e.tracer != nil {
		traceStartNs = e.tracer.rel()
	}
	workerGas, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	validationStartGas := workerGas
	data := e.txExecData[txIndex].data.Load()
	if data == nil {
		e.txMeta[txIndex].state.Store(slotReady)
		return fmt.Errorf("tx %d ready without execution data", txIndex)
	}
	validateVersion := commitVersionForWorkerGas(workerGas, txIndex)
	validateStart := time.Now()
	valid, err := e.core.validateTx(ctx, txIndex, data, workerID, validateVersion)
	validateDuration := time.Since(validateStart)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	workerGas, err = e.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	durations[txIndex].readSetValidation = validateDuration
	durations[txIndex].readSetValidationRatio = runtimeGasRatio(workerGas-validationStartGas, validateDuration)
	wasReexecuted := false
	if !valid {
		wasReexecuted = true
		// The reexecution runs on this worker, so the transaction must fit
		// this worker's remaining budget, as at an execution claim.
		if err := e.checkFits(workerID, txIndex); err != nil {
			return err
		}
		reexecutionStartGas := workerGas
		reexecTraceStartNs := int64(0)
		if e.tracer != nil {
			reexecTraceStartNs = e.tracer.rel()
		}
		start := time.Now()
		// reexecution without resampling read version - since there will not be any concurrent writes
		reexecData, err := e.core.executeTx(ctx, workerID, txIndex, validateVersion)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		if err := e.refundAttempt(workerID, txIndex, reexecData); err != nil {
			e.core.releaseExecutionData(reexecData)
			return err
		}
		reexecutionDuration := time.Since(start)
		old := e.txExecData[txIndex].data.Swap(reexecData)
		e.core.releaseExecutionData(old)
		data = reexecData
		durations[txIndex].reExecution = reexecutionDuration
		durations[txIndex].lastExecutionDuration = reexecutionDuration
		durations[txIndex].reExecCount++
		workerGas, err = e.core.workerGasConsumed(workerID)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		durations[txIndex].reExecutionRatio = runtimeGasRatio(workerGas-reexecutionStartGas, reexecutionDuration)
		// Inline re-execution shows up as its own E row (incarnation 1) so
		// execution attempts stay one-row-per-attempt across executors. It
		// overlaps the surrounding V row's span by construction.
		if e.tracer != nil {
			tr := TaskTrace{
				Kind:        TaskTraceKindExecute,
				TxIndex:     txIndex,
				Incarnation: 1,
				ClaimGas:    reexecutionStartGas,
				EndGas:      workerGas,
				StartNs:     reexecTraceStartNs,
				EndNs:       e.tracer.rel(),
				Flag:        TaskTraceFlagOK,
				DataLen:     len(e.core.txs[txIndex].Data()),
			}
			if data.exec != nil {
				tr.GasUsed = data.exec.GasUsed
			}
			e.tracer.add(workerID, tr)
		}
	}

	writeSetCommitStartGas := workerGas
	writeSetCommitStart := time.Now()
	if data.exec.Err == nil {
		commitGas, err := data.txState.EstimateCommitGas()
		if err != nil {
			e.txMeta[txIndex].state.Store(slotReady)
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		if err := e.core.AddTopLevelGas(workerID, commitGas); err != nil {
			e.txMeta[txIndex].state.Store(slotReady)
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		workerGas, err = e.core.workerGasConsumed(workerID)
		if err != nil {
			e.txMeta[txIndex].state.Store(slotReady)
			return &TxIndexedError{Index: txIndex, Err: err}
		}
	}
	// Trace fields sourced from `data` must be captured before commitTx /
	// releaseExecutionData recycle it into the pool.
	var traceGasUsed uint64
	var traceReads uint64
	if e.tracer != nil {
		if data.exec != nil {
			traceGasUsed = data.exec.GasUsed
		}
		if bts, ok := data.txState.(blockSTMTxAccessor); ok {
			_, robjs, _ := summarizeReadSet(bts.ReadSet())
			traceReads = uint64(robjs)
		}
	}
	commitVersion := commitVersionForWorkerGas(workerGas, txIndex)
	result, err := e.core.commitTxWithFitCheck(txIndex, data, commitVersion, workerID, !e.fitCheckedAtClaim)
	writeSetCommitDuration := time.Since(writeSetCommitStart)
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
	durations[txIndex].writeSetCommit = writeSetCommitDuration
	// Re-sample after commit to publish the completed boundary. Any commit gas
	// (EstimateCommitGas) was charged before the commit version was derived;
	// commitTxWithFitCheck adds the +1 bump only after the whole write set is
	// visible.
	workerGas, err = e.core.workerGasConsumed(workerID)
	if err != nil {
		e.txMeta[txIndex].state.Store(slotCommitted)
		receipts[txIndex] = result.Receipt
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	durations[txIndex].writeSetCommitRatio = runtimeGasRatio(workerGas-writeSetCommitStartGas, writeSetCommitDuration)
	// Publish the commit boundary before exposing the committed state so
	// successors never observe slotCommitted without its ordering metadata.
	e.txMeta[txIndex].commitCompletionPos.Store(workerPositionForGas(workerGas, workerID))
	e.txMeta[txIndex].state.Store(slotCommitted)
	receipts[txIndex] = result.Receipt
	// V row spans validate + optional inline re-execution + commit; the
	// re-execution also emitted its own E row above. Assembled from values
	// captured before the data release; nothing here touches slot ordering.
	if e.tracer != nil {
		flag := TaskTraceFlagOK
		if wasReexecuted {
			flag = TaskTraceFlagAbort
		}
		e.tracer.add(workerID, TaskTrace{
			Kind:     TaskTraceKindValidate,
			TxIndex:  txIndex,
			ClaimGas: validationStartGas,
			EndGas:   workerGas,
			GasUsed:  traceGasUsed,
			Reads:    traceReads,
			StartNs:  traceStartNs,
			EndNs:    e.tracer.rel(),
			WaitNs:   waitNs,
			Flag:     flag,
		})
	}
	return nil
}

func runtimeGasRatio(gasDelta uint64, duration time.Duration) float64 {
	if duration <= 0 {
		return 0
	}
	return float64(gasDelta) / float64(duration.Nanoseconds())
}

var _ Executor = (*DeterministicExecutor)(nil)
