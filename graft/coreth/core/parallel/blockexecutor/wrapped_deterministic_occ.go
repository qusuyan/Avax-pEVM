package blockexecutor

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/ava-labs/libevm/core/types"
)

// ExecutorTypeWrappedDeterministic selects the sequential-validate (OCC)
// scheduler run inside the generic deterministic scheduler wrapper
// (deterministic_wrapper.go). It produces the same schedule as the
// hand-written deterministic executor.
const ExecutorTypeWrappedDeterministic = "wrapped-deterministic"

// ExecutorTypeWrappedDeterministicEager is wrapped-deterministic with eager
// follow-ups (detWrapEagerBase): the worker that makes a validation task
// available starts it without passing the claim gate, as the hand-written
// deterministic executor does. Same schedule, different wall-clock behavior.
const ExecutorTypeWrappedDeterministicEager = "wrapped-deterministic-eager"

// NewWrappedDeterministicExecutorFactory builds the wrapped OCC executor on the
// same runtime and gas admission as NewDeterministicExecutorFactory.
func NewWrappedDeterministicExecutorFactory(cfg Config, b Builder) (Executor, error) {
	return newWrappedDeterministicExecutorFromBuilder(cfg, b, false)
}

// NewWrappedDeterministicEagerExecutorFactory builds the wrapped OCC executor
// with eager follow-ups.
func NewWrappedDeterministicEagerExecutorFactory(cfg Config, b Builder) (Executor, error) {
	return newWrappedDeterministicExecutorFromBuilder(cfg, b, true)
}

func newWrappedDeterministicExecutorFromBuilder(cfg Config, b Builder, eager bool) (Executor, error) {
	r, err := b.NewMVCCRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	e, err := newWrappedDeterministicExecutor(cfg, r)
	if err != nil {
		return nil, err
	}
	e.eager = eager
	return e, nil
}

// WrappedDeterministicExecutor is the OCC instantiation of the deterministic
// scheduler wrapper (paper §5.5). The base scheduler is sequential-validate's:
// execution tasks are issued from a cursor, transaction i's validation task
// becomes available once i has executed and i-1 has committed, and validation
// takes priority over execution. A validation task re-executes the
// transaction if its read set is stale and then commits it, so published
// writes are final.
//
// The wrapper makes the schedule deterministic. Every claim, validations
// included, goes through the claim gate, and the scheduler learns that an
// execution finished or a transaction committed only by materializing the
// logged notification. The schedule matches the deterministic executor's:
// transaction i is validated by the worker whose notification made the task
// available, i.e. whichever of i's execution and i-1's commit finished at the
// later (gas, workerID) position, because that worker is the first claimer to
// see both. The difference is in wall-clock time only: the deterministic
// executor lets that worker start the validation without waiting at the gate,
// which eager mode (wrapped-deterministic-eager) reproduces.
type WrappedDeterministicExecutor struct {
	cfg     Config
	core    *executorCore
	workers int
	eager   bool
}

func newWrappedDeterministicExecutor(cfg Config, runtimeCfg *Runtime) (*WrappedDeterministicExecutor, error) {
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
	core.deferSStoreGas()
	return &WrappedDeterministicExecutor{cfg: cfg, core: core, workers: workers}, nil
}

func (e *WrappedDeterministicExecutor) Run(ctx context.Context) (RunResult, error) {
	txCount := e.core.txCount()
	if txCount == 0 {
		return RunResult{}, nil
	}
	blockStart := time.Now()
	base := &wrappedOCCBase{
		core:       e.core,
		txCount:    txCount,
		execData:   make([]slotData, txCount),
		receipts:   make(types.Receipts, txCount),
		durations:  make([]slotDurations, txCount),
		blockStart: blockStart,
		valTaken:   make([]atomic.Bool, txCount),
		execDone:   make([]bool, txCount),
		validating: -1,
	}
	name := ExecutorTypeWrappedDeterministic
	if e.eager {
		name = ExecutorTypeWrappedDeterministicEager
		base.execEnd = make([]atomic.Uint64, txCount)
		base.commitEnd = make([]atomic.Uint64, txCount)
		base.last = make([]wrappedOCCTask, e.workers)
	}
	base.tracer = newTaskTracerIfEnabled(e.workers, txCount, func() int64 { return int64(time.Since(blockStart)) })
	w := newDetWrapper[wrappedOCCTask, wrappedOCCNote](detWrapConfig{
		name:       name,
		workers:    e.workers,
		visibility: detWrapPositionInclusive,
		idle:       detWrapIdleExit,
		bump:       0, // the commit bumps inside commitTx
		eager:      e.eager,
	}, e.core, base)
	stats, err := w.run(ctx)
	if err != nil {
		return RunResult{}, err
	}
	// Every worker exits only once it finds nothing to claim, and the last
	// commit is claimed by a live worker, so a clean run commits everything.
	// The claim-side state is safe to read: all workers have exited.
	if base.nextCommit != txCount {
		return RunResult{}, fmt.Errorf("executor ended before all txs committed: committed=%d total=%d", base.nextCommit, txCount)
	}
	if err := e.core.writeBack(); err != nil {
		return RunResult{}, err
	}
	res := base.durationsResult()
	res.Receipts = base.receipts
	res.TotalWorkerRunTime = stats.totalWorkerRunTime
	res.TotalSpinWaitTime = stats.totalSpinWaitTime
	res.TaskTraces = base.tracer.merge()
	return res, nil
}

type wrappedOCCTaskKind uint8

const (
	wrappedOCCExecute wrappedOCCTaskKind = iota + 1
	wrappedOCCValidate
)

// wrappedOCCTask is a claimed task. Its notification (wrappedOCCNote) has the
// same shape: an execute notification says the transaction finished
// executing, a validate notification that it committed.
type wrappedOCCTask struct {
	kind    wrappedOCCTaskKind
	txIndex int
}

type wrappedOCCNote = wrappedOCCTask

// wrappedOCCBase is the sequential-validate scheduler and its task handlers.
type wrappedOCCBase struct {
	core    *executorCore
	txCount int

	// Task side. execData hands a transaction's execution result to its
	// validation task: it is stored before the execute notification is
	// logged (and, in eager mode, before execEnd is published), and the
	// validation is claimed only after one of the two is observed.
	execData   []slotData
	receipts   types.Receipts
	durations  []slotDurations
	blockStart time.Time
	tracer     *taskTracer
	// valTaken marks each validation task once claimed, through the gate or
	// eagerly, so the other path never hands it out again.
	valTaken []atomic.Bool

	// Eager mode only (nil otherwise). execEnd[i] and commitEnd[i] are the
	// (gas, workerID) positions, plus one, at which i finished executing and
	// committing, published before the task's notification. last[w] is
	// worker w's most recent task, touched only by w.
	execEnd   []atomic.Uint64
	commitEnd []atomic.Uint64
	last      []wrappedOCCTask

	// Claim side, touched only by the worker that passed the claim gate.
	nextExec   int    // next transaction to issue for execution
	nextCommit int    // transactions [0, nextCommit) have committed
	execDone   []bool // execute notifications materialized so far
	validating int    // transaction whose validation is claimed, or -1
}

var _ detWrapBase[wrappedOCCTask, wrappedOCCNote] = (*wrappedOCCBase)(nil)

func (b *wrappedOCCBase) materialize(n wrappedOCCNote, _ uint64) {
	switch n.kind {
	case wrappedOCCExecute:
		b.execDone[n.txIndex] = true
	case wrappedOCCValidate:
		if n.txIndex != b.nextCommit {
			panic(fmt.Sprintf("%s: tx %d committed out of order (next %d)", ExecutorTypeWrappedDeterministic, n.txIndex, b.nextCommit))
		}
		b.nextCommit++
		b.validating = -1
	}
}

// nextTask is sequential-validate's claim: validate the next transaction to
// commit if it has executed, otherwise issue the next execution.
func (b *wrappedOCCBase) nextTask(_ int, _ uint64) (wrappedOCCTask, detWrapNextKind, error) {
	if v := b.nextCommit; v < b.txCount && v != b.validating && b.execDone[v] {
		b.validating = v
		// In eager mode the worker that made the task available may already
		// have started it; it is the only worker that could.
		if b.valTaken[v].CompareAndSwap(false, true) {
			return wrappedOCCTask{kind: wrappedOCCValidate, txIndex: v}, detWrapTask, nil
		}
	}
	if b.nextExec < b.txCount {
		i := b.nextExec
		b.nextExec++
		return wrappedOCCTask{kind: wrappedOCCExecute, txIndex: i}, detWrapTask, nil
	}
	return wrappedOCCTask{}, detWrapNone, nil
}

// eagerTask hands worker w the validation its last task made available,
// once w can tell from the published completion positions that the other
// enabling task finished at or before w's position. That is the task a gated
// claim at w's position would give w; and the validation reads only state
// committed by earlier transactions, which sequential commit makes final, so
// it can start before w passes the gate. This is the deterministic
// executor's continuation rule.
func (b *wrappedOCCBase) eagerTask(workerID int, gas uint64) (wrappedOCCTask, bool) {
	pos := workerPositionForGas(gas, workerID)
	finishedBy := func(end *atomic.Uint64) bool {
		e := end.Load()
		return e != 0 && e-1 <= pos
	}
	var v int
	switch last := b.last[workerID]; last.kind {
	case wrappedOCCExecute:
		v = last.txIndex
		if v > 0 && !finishedBy(&b.commitEnd[v-1]) {
			return wrappedOCCTask{}, false
		}
	case wrappedOCCValidate:
		v = last.txIndex + 1
		if v >= b.txCount || !finishedBy(&b.execEnd[v]) {
			return wrappedOCCTask{}, false
		}
	default:
		return wrappedOCCTask{}, false
	}
	if !b.valTaken[v].CompareAndSwap(false, true) {
		return wrappedOCCTask{}, false
	}
	return wrappedOCCTask{kind: wrappedOCCValidate, txIndex: v}, true
}

// enabling and drained are unused: OCC workers exit instead of skipping ahead.
func (b *wrappedOCCBase) enabling(wrappedOCCNote) bool { return true }
func (b *wrappedOCCBase) drained() bool                { return b.nextCommit == b.txCount }

func (b *wrappedOCCBase) runTask(ctx context.Context, workerID int, task wrappedOCCTask, _ uint64, waitNs int64) (wrappedOCCNote, bool, error) {
	var err error
	switch task.kind {
	case wrappedOCCExecute:
		err = b.runExecution(ctx, workerID, task.txIndex, waitNs)
	case wrappedOCCValidate:
		err = b.runValidation(ctx, workerID, task.txIndex, waitNs)
	default:
		err = fmt.Errorf("%s: unknown task kind %d", ExecutorTypeWrappedDeterministic, task.kind)
	}
	if err != nil {
		return wrappedOCCNote{}, false, err
	}
	if b.last != nil {
		b.last[workerID] = task
	}
	return task, true, nil
}

// runExecution is DeterministicExecutor.runExecutionTask with the slot
// publication replaced by the execute notification.
func (b *wrappedOCCBase) runExecution(ctx context.Context, workerID int, txIndex int, waitNs int64) error {
	traceStartNs := int64(0)
	if b.tracer != nil {
		traceStartNs = b.tracer.rel()
	}
	workerGas, err := b.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	executionStartGas := workerGas
	startVersion := startVersionForWorkerGas(workerGas)
	start := time.Now()
	data, err := b.core.executeTx(ctx, workerID, txIndex, startVersion)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	executionDuration := time.Since(start)
	b.durations[txIndex].firstExecution = executionDuration
	b.durations[txIndex].lastExecutionDuration = executionDuration
	b.durations[txIndex].firstExecutionFinish = time.Since(b.blockStart)

	workerGas, err = b.core.workerGasConsumed(workerID)
	if err != nil {
		b.core.releaseExecutionData(data)
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	b.durations[txIndex].firstExecutionRatio = runtimeGasRatio(workerGas-executionStartGas, executionDuration)
	if b.tracer != nil {
		tr := TaskTrace{
			Kind:     TaskTraceKindExecute,
			TxIndex:  txIndex,
			ClaimGas: executionStartGas,
			EndGas:   workerGas,
			StartNs:  traceStartNs,
			EndNs:    b.tracer.rel(),
			WaitNs:   waitNs,
			Flag:     TaskTraceFlagOK,
			DataLen:  len(b.core.txs[txIndex].Data()),
		}
		if data.exec != nil {
			tr.GasUsed = data.exec.GasUsed
		}
		if bts, ok := data.txState.(blockSTMTxAccessor); ok {
			tr.ReadAccts, tr.ReadObjs, tr.CodeAccts = summarizeReadSet(bts.ReadSet())
			tr.WriteAccts, tr.WriteObjs = summarizeWriteSet(bts.WriteSet())
		}
		b.tracer.add(workerID, tr)
	}
	b.execData[txIndex].data.Store(data)
	if b.execEnd != nil {
		b.execEnd[txIndex].Store(workerPositionForGas(workerGas, workerID) + 1)
	}
	return nil
}

// runValidation is DeterministicExecutor.runValidationTask with the slot
// publication replaced by the validate (commit) notification.
func (b *wrappedOCCBase) runValidation(ctx context.Context, workerID int, txIndex int, waitNs int64) error {
	traceStartNs := int64(0)
	if b.tracer != nil {
		traceStartNs = b.tracer.rel()
	}
	workerGas, err := b.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	validationStartGas := workerGas
	data := b.execData[txIndex].data.Load()
	if data == nil {
		return fmt.Errorf("tx %d validated without execution data", txIndex)
	}
	validateVersion := commitVersionForWorkerGas(workerGas, txIndex)
	validateStart := time.Now()
	valid, err := b.core.validateTx(ctx, txIndex, data, workerID, validateVersion)
	validateDuration := time.Since(validateStart)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	workerGas, err = b.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	b.durations[txIndex].readSetValidation = validateDuration
	b.durations[txIndex].readSetValidationRatio = runtimeGasRatio(workerGas-validationStartGas, validateDuration)
	wasReexecuted := false
	if !valid {
		wasReexecuted = true
		reexecutionStartGas := workerGas
		reexecTraceStartNs := int64(0)
		if b.tracer != nil {
			reexecTraceStartNs = b.tracer.rel()
		}
		start := time.Now()
		// Sequential validation: every predecessor has committed and no later
		// transaction can, so the re-execution reuses the validation version.
		reexecData, err := b.core.executeTx(ctx, workerID, txIndex, validateVersion)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		reexecutionDuration := time.Since(start)
		old := b.execData[txIndex].data.Swap(reexecData)
		b.core.releaseExecutionData(old)
		data = reexecData
		b.durations[txIndex].reExecution = reexecutionDuration
		b.durations[txIndex].lastExecutionDuration = reexecutionDuration
		b.durations[txIndex].reExecCount++
		workerGas, err = b.core.workerGasConsumed(workerID)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		b.durations[txIndex].reExecutionRatio = runtimeGasRatio(workerGas-reexecutionStartGas, reexecutionDuration)
		if b.tracer != nil {
			tr := TaskTrace{
				Kind:        TaskTraceKindExecute,
				TxIndex:     txIndex,
				Incarnation: 1,
				ClaimGas:    reexecutionStartGas,
				EndGas:      workerGas,
				StartNs:     reexecTraceStartNs,
				EndNs:       b.tracer.rel(),
				Flag:        TaskTraceFlagOK,
				DataLen:     len(b.core.txs[txIndex].Data()),
			}
			if data.exec != nil {
				tr.GasUsed = data.exec.GasUsed
			}
			b.tracer.add(workerID, tr)
		}
	}

	writeSetCommitStartGas := workerGas
	writeSetCommitStart := time.Now()
	if data.exec.Err == nil {
		commitGas, err := data.txState.EstimateCommitGas()
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		if err := b.core.AddTopLevelGas(workerID, commitGas); err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		workerGas, err = b.core.workerGasConsumed(workerID)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
	}
	var traceGasUsed, traceReads uint64
	if b.tracer != nil {
		if data.exec != nil {
			traceGasUsed = data.exec.GasUsed
		}
		if bts, ok := data.txState.(blockSTMTxAccessor); ok {
			_, robjs, _ := summarizeReadSet(bts.ReadSet())
			traceReads = uint64(robjs)
		}
	}
	commitVersion := commitVersionForWorkerGas(workerGas, txIndex)
	result, err := b.core.commitTx(txIndex, data, commitVersion, workerID)
	writeSetCommitDuration := time.Since(writeSetCommitStart)
	b.execData[txIndex].data.Store(nil)
	b.core.releaseExecutionData(data)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	if result.Err != nil {
		return &TxIndexedError{Index: txIndex, Err: result.Err}
	}
	b.durations[txIndex].writeSetCommit = writeSetCommitDuration
	// commitTx ended with the +1 bump; the commit notification is stamped at
	// the resulting position, which the worker's own next claim includes.
	workerGas, err = b.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	b.durations[txIndex].writeSetCommitRatio = runtimeGasRatio(workerGas-writeSetCommitStartGas, writeSetCommitDuration)
	b.receipts[txIndex] = result.Receipt
	if b.commitEnd != nil {
		b.commitEnd[txIndex].Store(workerPositionForGas(workerGas, workerID) + 1)
	}
	if b.tracer != nil {
		flag := TaskTraceFlagOK
		if wasReexecuted {
			flag = TaskTraceFlagAbort
		}
		b.tracer.add(workerID, TaskTrace{
			Kind:     TaskTraceKindValidate,
			TxIndex:  txIndex,
			ClaimGas: validationStartGas,
			EndGas:   workerGas,
			GasUsed:  traceGasUsed,
			Reads:    traceReads,
			StartNs:  traceStartNs,
			EndNs:    b.tracer.rel(),
			WaitNs:   waitNs,
			Flag:     flag,
		})
	}
	return nil
}

// durationsResult assembles the per-transaction metrics exactly as
// DeterministicExecutor.Run does.
func (b *wrappedOCCBase) durationsResult() RunResult {
	n := b.txCount
	res := RunResult{
		FirstExecutionTimes:        make([]time.Duration, n),
		ReexecutionTimes:           make([]time.Duration, n),
		ReexecCounts:               make([]int64, n),
		LastExecutionTimes:         make([]time.Duration, n),
		ReadSetValidationTimes:     make([]time.Duration, n),
		WriteSetCommitTimes:        make([]time.Duration, n),
		FirstExecutionGasRatios:    make([]float64, n),
		ReadSetValidationGasRatios: make([]float64, n),
		ReexecutionGasRatios:       make([]float64, n),
		WriteSetCommitGasRatios:    make([]float64, n),
	}
	for i := 0; i < n; i++ {
		d := &b.durations[i]
		res.FirstExecutionTimes[i] = d.firstExecution
		res.ReadSetValidationTimes[i] = d.readSetValidation
		res.WriteSetCommitTimes[i] = d.writeSetCommit
		if d.firstExecutionFinish > res.FirstExecFinish {
			res.FirstExecFinish = d.firstExecutionFinish
		}
		res.ReexecutionTimes[i] = d.reExecution
		res.ReexecCounts[i] = d.reExecCount
		res.FirstExecutionGasRatios[i] = d.firstExecutionRatio
		res.ReadSetValidationGasRatios[i] = d.readSetValidationRatio
		res.ReexecutionGasRatios[i] = d.reExecutionRatio
		res.WriteSetCommitGasRatios[i] = d.writeSetCommitRatio
		res.LastExecutionTimes[i] = d.lastExecutionDuration
	}
	return res
}

var _ Executor = (*WrappedDeterministicExecutor)(nil)
