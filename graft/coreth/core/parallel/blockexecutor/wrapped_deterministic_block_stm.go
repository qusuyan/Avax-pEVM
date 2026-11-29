package blockexecutor

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	ethparams "github.com/ava-labs/libevm/params"
)

// ExecutorTypeWrappedDeterministicBlockSTM selects the BlockSTM scheduler run
// inside the generic deterministic scheduler wrapper
// (deterministic_wrapper.go). It produces the same schedule as the
// hand-written deterministic-block-stm executor.
const ExecutorTypeWrappedDeterministicBlockSTM = "wrapped-deterministic-block-stm"

// NewWrappedDeterministicBlockSTMExecutorFactory builds the wrapped BlockSTM
// executor on the same runtime as NewDeterministicBlockSTMExecutorFactory.
func NewWrappedDeterministicBlockSTMExecutorFactory(cfg Config, b Builder) (Executor, error) {
	db, ok := b.(deterministicBlockSTMRuntimeBuilder)
	if !ok {
		return nil, fmt.Errorf("%s executor requires a builder providing NewDeterministicBlockSTMRuntime, got %T", ExecutorTypeWrappedDeterministicBlockSTM, b)
	}
	r, err := db.NewDeterministicBlockSTMRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	return newWrappedDeterministicBlockSTMExecutor(cfg, r)
}

// WrappedDeterministicBlockSTMExecutor is the BlockSTM instantiation of the
// deterministic scheduler wrapper (paper §5.5). Write sets are published at
// the end of execution tasks into the gas-versioned block state; a validation
// task only checks the read set and, if it is stale, replaces the published
// writes with estimates and makes the transaction re-executable.
//
// The base scheduler keeps BlockSTM's two next cursors, one per task kind,
// and the per-transaction status/incarnation state machine. Where BlockSTM
// lets the finishing worker continue with a follow-up task or moves the
// cursors in place, the follow-up goes to one of two pending queues instead,
// and the whole task-end update is a logged notification: a publication, an
// execution blocked on an estimate, or an abort. A task is pending if its
// index is at or after its cursor or it is in its pending queue. The policy
// details (validate only below the execution cursor, point versus sweep
// validation after a publication, the dependency wake rule) are the
// deterministic-block-stm executor's, so the two produce the same schedule.
type WrappedDeterministicBlockSTMExecutor struct {
	cfg     Config
	core    *executorCore
	mvmem   *parallel.StateDBDeterministicBlockSTMBlockState
	workers int
}

func newWrappedDeterministicBlockSTMExecutor(cfg Config, runtimeCfg *Runtime) (*WrappedDeterministicBlockSTMExecutor, error) {
	mvmem, ok := runtimeCfg.BlockState.(*parallel.StateDBDeterministicBlockSTMBlockState)
	if !ok {
		return nil, fmt.Errorf("%s executor requires *parallel.StateDBDeterministicBlockSTMBlockState block state, got %T", ExecutorTypeWrappedDeterministicBlockSTM, runtimeCfg.BlockState)
	}
	if runtimeCfg.TxnStateFactory == nil {
		return nil, fmt.Errorf("%s executor requires a non-nil TxnState factory", ExecutorTypeWrappedDeterministicBlockSTM)
	}
	if len(runtimeCfg.Txs) > parallel.DetBlockSTMMaxTxCount {
		return nil, fmt.Errorf("tx count %d exceeds deterministic-block-stm packing limit %d", len(runtimeCfg.Txs), parallel.DetBlockSTMMaxTxCount)
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers <= 0 {
			workers = 1
		}
	}
	if workers > parallel.DetBlockSTMMaxTxCount {
		return nil, fmt.Errorf("worker count %d exceeds deterministic-block-stm packing limit %d", workers, parallel.DetBlockSTMMaxTxCount)
	}
	core, err := newExecutorCore(runtimeCfg, workers, newPerWorkerGasAdmission(workers, runtimeCfg.BlockGasLimit))
	if err != nil {
		return nil, err
	}
	core.deferSStoreGas()
	return &WrappedDeterministicBlockSTMExecutor{cfg: cfg, core: core, mvmem: mvmem, workers: workers}, nil
}

func (e *WrappedDeterministicBlockSTMExecutor) Run(ctx context.Context) (RunResult, error) {
	txCount := e.core.txCount()
	if txCount == 0 {
		return RunResult{}, nil
	}
	blockStart := time.Now()
	base := newWrappedBlockSTMBase(e.core, e.mvmem, txCount, blockStart)
	base.tracer = newTaskTracerIfEnabled(e.workers, txCount, func() int64 { return int64(time.Since(blockStart)) })
	w := newDetWrapper[wrappedBSTMTask, wrappedBSTMNote](detWrapConfig{
		name:       ExecutorTypeWrappedDeterministicBlockSTM,
		workers:    e.workers,
		visibility: detWrapGasStrict,
		idle:       detWrapIdleSkipAhead,
		bump:       1,
	}, e.core, base)
	w.tracer = base.tracer
	stats, err := w.run(ctx)
	if err != nil {
		return RunResult{}, err
	}
	return e.finalize(stats, base)
}

// finalize assembles the result exactly as DeterministicBlockSTMExecutor.Run
// does.
func (e *WrappedDeterministicBlockSTMExecutor) finalize(stats detWrapStats, base *wrappedBlockSTMBase) (RunResult, error) {
	if !stats.done {
		return RunResult{}, fmt.Errorf("%s: workers exited before completion", ExecutorTypeWrappedDeterministicBlockSTM)
	}
	if e.mvmem.HasDanglingEstimates() {
		return RunResult{}, fmt.Errorf("%s: estimates remain after scheduler completion", ExecutorTypeWrappedDeterministicBlockSTM)
	}
	txCount := base.txCount
	durations := base.durations
	receipts := make(types.Receipts, txCount)
	cumulativeGas := uint64(0)
	firstExecutionTimes := make([]time.Duration, txCount)
	firstExecFinish := time.Duration(0)
	reexecutionTimes := make([]time.Duration, txCount)
	reexecCounts := make([]int64, txCount)
	lastExecTimes := make([]time.Duration, txCount)
	readSetValidationTimes := make([]time.Duration, txCount)
	for i := 0; i < txCount; i++ {
		data := base.finalData[i].Load()
		if data == nil {
			return RunResult{}, fmt.Errorf("%s: tx %d has no committed execution data", ExecutorTypeWrappedDeterministicBlockSTM, i)
		}
		if data.exec == nil {
			return RunResult{}, fmt.Errorf("%s: tx %d has no execution result", ExecutorTypeWrappedDeterministicBlockSTM, i)
		}
		// A final failed application means the transaction fails against its
		// true predecessor state, so the block is invalid.
		if data.exec.Err != nil {
			return RunResult{}, &TxIndexedError{Index: i, Err: data.exec.Err}
		}
		cumulativeGas += data.exec.GasUsed
		if cumulativeGas > e.core.runtime.BlockGasLimit {
			return RunResult{}, &TxIndexedError{Index: i, Err: fmt.Errorf("%s: cumulative gas %d exceeds block gas limit %d", ExecutorTypeWrappedDeterministicBlockSTM, cumulativeGas, e.core.runtime.BlockGasLimit)}
		}
		receipts[i] = e.core.runtime.BuildReceipt(i, data.txState, data.exec, cumulativeGas)
		firstExecutionTimes[i] = durations[i].firstExecution
		if durations[i].firstExecutionFinish > firstExecFinish {
			firstExecFinish = durations[i].firstExecutionFinish
		}
		reexecutionTimes[i] = durations[i].reExecution
		reexecCounts[i] = durations[i].reExecCount
		lastExecTimes[i] = durations[i].lastExecutionDuration
		readSetValidationTimes[i] = durations[i].readSetValidation
	}
	if err := e.core.writeBack(); err != nil {
		return RunResult{}, err
	}
	return RunResult{
		Receipts:               receipts,
		FirstExecutionTimes:    firstExecutionTimes,
		FirstExecFinish:        firstExecFinish,
		ReexecutionTimes:       reexecutionTimes,
		ReexecCounts:           reexecCounts,
		LastExecutionTimes:     lastExecTimes,
		ReadSetValidationTimes: readSetValidationTimes,
		TotalWorkerRunTime:     stats.totalWorkerRunTime,
		TotalSpinWaitTime:      stats.totalSpinWaitTime,
		TaskTraces:             base.tracer.merge(),
	}, nil
}

// wrappedBSTMTask is a claimed task.
type wrappedBSTMTask struct {
	kind        detTaskKind // detTaskExecute or detTaskValidate
	txIndex     int
	incarnation uint32
}

type wrappedBSTMNoteKind uint8

const (
	// wrappedBSTMPublished: an execution published its write set.
	wrappedBSTMPublished wrappedBSTMNoteKind = iota + 1
	// wrappedBSTMBlocked: an execution read an estimate and was dropped.
	wrappedBSTMBlocked
	// wrappedBSTMAborted: a validation failed and estimated the write set.
	wrappedBSTMAborted
)

// wrappedBSTMNote is a task-finish notification.
type wrappedBSTMNote struct {
	kind        wrappedBSTMNoteKind
	txIndex     int
	incarnation uint32
	// Published: the incarnation wrote no key its predecessor did not, so
	// only this transaction needs validating (a point), not its successors (a
	// sweep).
	didNotWriteNewKeys bool
	// Blocked: the transaction whose estimate the execution read, and the gas
	// at which the execution was claimed. The execution waits for the
	// blocker's first publication at or above that gas: none can exist
	// between the estimate it read and its claim.
	blocker       int
	attemptCutoff uint64
}

// wrappedBlockSTMBase is the BlockSTM scheduler and its task handlers.
type wrappedBlockSTMBase struct {
	core    *executorCore
	mvmem   *parallel.StateDBDeterministicBlockSTMBlockState
	txCount int

	// Task side.
	finalData  []atomic.Pointer[txExecutionData]
	durations  []slotDurations
	blockStart time.Time
	tracer     *taskTracer
	// abortedThrough[t] is one past the highest incarnation of t whose
	// estimates have been appended. Two validations of the same incarnation
	// can both fail: both are claimed at the same gas, the second after the
	// first has finished (a validation does not move its worker's clock, so
	// it holds the gate). Only the first appends estimates and logs the
	// abort; the second would append the identical entries at the identical
	// gas, so which one wins is unobservable.
	abortedThrough []atomic.Uint32

	// Claim side, touched only by the worker that passed the claim gate.
	status        []detTxStatus
	inc           []uint32
	execBase      int        // next fresh transaction to issue
	execPending   detIntSet  // re-executions below execBase
	valBase       int        // validation scan frontier
	valPending    detIntSet  // re-validations below valBase
	executedCount int        // transactions whose status is Executed
	publishes     [][]uint64 // materialized publication gas, per transaction
	dependents    [][]int    // transactions blocked on each transaction
}

var _ detWrapBase[wrappedBSTMTask, wrappedBSTMNote] = (*wrappedBlockSTMBase)(nil)

func newWrappedBlockSTMBase(core *executorCore, mvmem *parallel.StateDBDeterministicBlockSTMBlockState, txCount int, blockStart time.Time) *wrappedBlockSTMBase {
	return &wrappedBlockSTMBase{
		core:           core,
		mvmem:          mvmem,
		txCount:        txCount,
		finalData:      make([]atomic.Pointer[txExecutionData], txCount),
		durations:      make([]slotDurations, txCount),
		blockStart:     blockStart,
		abortedThrough: make([]atomic.Uint32, txCount),
		status:         make([]detTxStatus, txCount),
		inc:            make([]uint32, txCount),
		publishes:      make([][]uint64, txCount),
		dependents:     make([][]int, txCount),
	}
}

// ============================ Claim side ============================

func (b *wrappedBlockSTMBase) materialize(n wrappedBSTMNote, gas uint64) {
	t := n.txIndex
	switch n.kind {
	case wrappedBSTMPublished:
		if b.status[t] != detStatusExecuting || b.inc[t] != n.incarnation {
			panic(fmt.Sprintf("%s: tx %d published incarnation %d in status %d incarnation %d", ExecutorTypeWrappedDeterministicBlockSTM, t, n.incarnation, b.status[t], b.inc[t]))
		}
		b.status[t] = detStatusExecuted
		b.executedCount++
		b.publishes[t] = append(b.publishes[t], gas)
		// Notifications materialize in gas order, so every dependent
		// registered so far blocked at or below this publication's gas: it
		// wakes now.
		for _, d := range b.dependents[t] {
			b.wake(d)
		}
		b.dependents[t] = nil
		if n.didNotWriteNewKeys {
			b.validatePoint(t)
		} else {
			b.validateSweep(t)
		}
	case wrappedBSTMBlocked:
		if b.status[t] != detStatusExecuting || b.inc[t] != n.incarnation {
			panic(fmt.Sprintf("%s: tx %d blocked at incarnation %d in status %d incarnation %d", ExecutorTypeWrappedDeterministicBlockSTM, t, n.incarnation, b.status[t], b.inc[t]))
		}
		b.inc[t] = b.nextIncarnation(t)
		b.status[t] = detStatusBlocked
		if _, ok := b.publishAtOrAbove(n.blocker, n.attemptCutoff); ok {
			// The publication it waits for has materialized, below this
			// notification's gas.
			b.wake(t)
		} else {
			b.dependents[n.blocker] = append(b.dependents[n.blocker], t)
		}
	case wrappedBSTMAborted:
		if b.status[t] != detStatusExecuted || b.inc[t] != n.incarnation {
			panic(fmt.Sprintf("%s: tx %d aborted at incarnation %d in status %d incarnation %d", ExecutorTypeWrappedDeterministicBlockSTM, t, n.incarnation, b.status[t], b.inc[t]))
		}
		b.inc[t] = b.nextIncarnation(t)
		b.status[t] = detStatusReadyA
		b.executedCount--
		// Successors revalidate past the estimates; t re-executes.
		b.validateSweep(t + 1)
		b.executePoint(t)
	default:
		panic(fmt.Sprintf("%s: unknown notification kind %d", ExecutorTypeWrappedDeterministicBlockSTM, n.kind))
	}
}

func (b *wrappedBlockSTMBase) nextIncarnation(t int) uint32 {
	next := b.inc[t] + 1
	if uint64(next) > detSlotIncarnationMask {
		panic(fmt.Sprintf("%s: tx %d exceeded incarnation limit", ExecutorTypeWrappedDeterministicBlockSTM, t))
	}
	return next
}

func (b *wrappedBlockSTMBase) wake(t int) {
	b.status[t] = detStatusReadyW
	b.executePoint(t)
}

// publishAtOrAbove returns blocker's first materialized publication at or
// above gas.
func (b *wrappedBlockSTMBase) publishAtOrAbove(blocker int, gas uint64) (uint64, bool) {
	for _, g := range b.publishes[blocker] {
		if g >= gas {
			return g, true
		}
	}
	return 0, false
}

// The cursor updates. Only indexes behind a cursor are queued: the cursor
// covers everything at or above it when it gets there. A validation sweep
// rewinds the validation cursor; queued entries it overtakes are pruned when
// the queue is next read.
func (b *wrappedBlockSTMBase) validatePoint(idx int) {
	if idx < b.valBase {
		b.valPending.insert(idx)
	}
}

func (b *wrappedBlockSTMBase) validateSweep(idx int) {
	if idx < b.valBase {
		b.valBase = idx
	}
}

func (b *wrappedBlockSTMBase) executePoint(idx int) {
	if idx < b.execBase {
		b.execPending.insert(idx)
	}
}

// nextTask is BlockSTM's claim with pending queues: validation first, but
// only below the execution cursor (validating a transaction that has not
// been issued is pointless), then re-executions, then the next fresh
// transaction.
func (b *wrappedBlockSTMBase) nextTask(workerID int, _ uint64) (wrappedBSTMTask, detWrapNextKind, error) {
	if v, fromCursor, ok := b.peekValidation(); ok && v < b.execBase {
		if fromCursor {
			b.valBase = v + 1
		} else {
			b.valPending.remove(v)
		}
		return wrappedBSTMTask{kind: detTaskValidate, txIndex: v, incarnation: b.inc[v]}, detWrapTask, nil
	}
	for {
		t, fromPending, ok := b.peekExecution()
		if !ok {
			break
		}
		st := b.status[t]
		if !fromPending {
			if st != detStatusReady {
				panic(fmt.Sprintf("%s: fresh tx %d in status %d", ExecutorTypeWrappedDeterministicBlockSTM, t, st))
			}
		} else if st != detStatusReadyA && st != detStatusReadyW {
			// Stale: the transaction moved on through a later cycle.
			b.execPending.remove(t)
			continue
		}
		if !b.canAfford(workerID, t) {
			// The worker's budget cannot cover the transaction: the block is
			// invalid. Remaining gas is a function of the worker's own
			// schedule, so this is deterministic.
			return wrappedBSTMTask{}, detWrapFail, &TxIndexedError{Index: t, Err: fmt.Errorf("gas limit reached")}
		}
		if fromPending {
			b.execPending.remove(t)
		} else {
			b.execBase++
		}
		b.status[t] = detStatusExecuting
		return wrappedBSTMTask{kind: detTaskExecute, txIndex: t, incarnation: b.inc[t]}, detWrapTask, nil
	}
	return wrappedBSTMTask{}, detWrapNone, nil
}

// peekValidation returns the next validation candidate without consuming it:
// the lowest queued re-validation still validatable (stale entries are
// dropped), else the next validatable index at or after the cursor, which
// skips past non-validatable indexes permanently, as BlockSTM's cursor does.
// The scan stops at the execution cursor: an index never issued cannot be
// Executed.
func (b *wrappedBlockSTMBase) peekValidation() (int, bool, bool) {
	for {
		v, ok := b.valPending.min()
		if !ok {
			break
		}
		if v >= b.valBase {
			b.valPending.items = b.valPending.items[:0]
			break
		}
		if b.status[v] != detStatusExecuted {
			b.valPending.remove(v)
			continue
		}
		return v, false, true
	}
	for b.valBase < b.execBase {
		t := b.valBase
		if b.status[t] == detStatusExecuted {
			return t, true, true
		}
		b.valBase++
	}
	return 0, false, false
}

func (b *wrappedBlockSTMBase) peekExecution() (int, bool, bool) {
	if t, ok := b.execPending.min(); ok {
		return t, true, true
	}
	if b.execBase < b.txCount {
		return b.execBase, false, true
	}
	return 0, false, false
}

func (b *wrappedBlockSTMBase) canAfford(workerID int, t int) bool {
	remaining, err := b.core.remainingGas(workerID)
	if err != nil {
		// The per-worker admission errors exactly when the worker's budget is
		// exhausted: report the indexed admission failure.
		return false
	}
	// Headroom for the execution pre-charge, which advances the clock before
	// the gas pool is built from the remaining budget.
	return b.core.txs[t].Gas()+ethparams.TxGas <= remaining
}

// enabling: a publication makes its transaction validatable and an abort
// makes it re-executable. A blocked execution can be woken by its own
// notification only if the publication it waits for has already
// materialized; otherwise that publication's notification wakes it.
func (b *wrappedBlockSTMBase) enabling(n wrappedBSTMNote) bool {
	if n.kind != wrappedBSTMBlocked {
		return true
	}
	_, ok := b.publishAtOrAbove(n.blocker, n.attemptCutoff)
	return ok
}

func (b *wrappedBlockSTMBase) drained() bool {
	return b.execBase >= b.txCount && b.valBase >= b.txCount &&
		b.execPending.empty() && b.valPending.empty() &&
		b.executedCount == b.txCount
}

// ============================ Task side ============================

func (b *wrappedBlockSTMBase) runTask(ctx context.Context, workerID int, task wrappedBSTMTask, claimGas uint64, waitNs int64) (wrappedBSTMNote, bool, error) {
	switch task.kind {
	case detTaskExecute:
		return b.runExecution(ctx, workerID, task, claimGas, waitNs)
	case detTaskValidate:
		return b.runValidation(workerID, task, claimGas, waitNs)
	default:
		return wrappedBSTMNote{}, false, fmt.Errorf("%s: unknown task kind %d", ExecutorTypeWrappedDeterministicBlockSTM, task.kind)
	}
}

// runExecution is DeterministicBlockSTMExecutor.runExecuteTask with the
// scheduler transitions replaced by the returned notification.
func (b *wrappedBlockSTMBase) runExecution(ctx context.Context, workerID int, task wrappedBSTMTask, p uint64, waitNs int64) (wrappedBSTMNote, bool, error) {
	startVersion := parallel.DetBlockSTMSnapshotVersion(p, task.txIndex)
	traceStartNs := int64(0)
	if b.tracer != nil {
		traceStartNs = b.tracer.rel()
	}
	start := time.Now()
	data, err := b.core.executeTx(ctx, workerID, task.txIndex, startVersion)
	if err != nil {
		return wrappedBSTMNote{}, false, &TxIndexedError{Index: task.txIndex, Err: err}
	}
	executionDuration := time.Since(start)

	// Stipend inflation is refunded per attempt so the per-worker budget
	// tracks consensus gas; the clock keeps it.
	stipendGas := data.stipendCount * ethparams.CallStipend
	if stipendGas > 0 {
		if err := b.core.gasAdmission.RefundGas(workerID, stipendGas); err != nil {
			return wrappedBSTMNote{}, false, &TxIndexedError{Index: task.txIndex, Err: err}
		}
	}
	endGas, err := b.core.workerGasConsumed(workerID)
	if err != nil {
		return wrappedBSTMNote{}, false, &TxIndexedError{Index: task.txIndex, Err: err}
	}
	bts, ok := data.txState.(blockSTMTxAccessor)
	if !ok {
		return wrappedBSTMNote{}, false, &TxIndexedError{Index: task.txIndex, Err: fmt.Errorf("txn state %T does not expose ReadSet/WriteSet/Preimages", data.txState)}
	}
	if data.exec != nil && isPoolStarvation(data.exec.Err) {
		// A pool-starved attempt is worker-budget exhaustion, not a
		// transaction result, and must never be published.
		b.core.releaseExecutionData(data)
		return wrappedBSTMNote{}, false, &TxIndexedError{Index: task.txIndex, Err: fmt.Errorf("gas limit reached")}
	}

	trace := func(flag string) {
		if b.tracer == nil {
			return
		}
		gasUsed := uint64(0)
		if data.exec != nil {
			gasUsed = data.exec.GasUsed
		}
		rAccts, rObjs, rCode := summarizeReadSet(bts.ReadSet())
		wAccts, wObjs := summarizeWriteSet(bts.WriteSet())
		b.tracer.add(workerID, TaskTrace{
			Kind:        TaskTraceKindExecute,
			TxIndex:     task.txIndex,
			Incarnation: task.incarnation,
			ClaimGas:    p,
			EndGas:      endGas,
			GasUsed:     gasUsed,
			StartNs:     traceStartNs,
			EndNs:       b.tracer.rel(),
			WaitNs:      waitNs,
			Flag:        flag,
			DataLen:     len(b.core.txs[task.txIndex].Data()),
			ReadAccts:   rAccts,
			ReadObjs:    rObjs,
			CodeAccts:   rCode,
			WriteAccts:  wAccts,
			WriteObjs:   wObjs,
		})
	}

	if blocker, blocked := bts.TakePendingDep(); blocked {
		if blocker >= task.txIndex {
			panic(fmt.Sprintf("%s: dependency cycle between tx %d and %d", ExecutorTypeWrappedDeterministicBlockSTM, task.txIndex, blocker))
		}
		// The attempt read an estimate: drop it (never recorded, so the
		// TxnState is recyclable). Its burn stays charged to the worker.
		trace(TaskTraceFlagBlocked)
		b.core.releaseExecutionData(data)
		return wrappedBSTMNote{
			kind:          wrappedBSTMBlocked,
			txIndex:       task.txIndex,
			incarnation:   task.incarnation,
			blocker:       blocker,
			attemptCutoff: p,
		}, true, nil
	}

	logs := bts.GetLogs(bts.TxHash(), 0, common.Hash{})
	if err := b.mvmem.AddLogs(task.txIndex, workerID, logs); err != nil {
		return wrappedBSTMNote{}, false, &TxIndexedError{Index: task.txIndex, Err: err}
	}
	if err := b.mvmem.AddPreimages(task.txIndex, workerID, bts.Preimages()); err != nil {
		return wrappedBSTMNote{}, false, &TxIndexedError{Index: task.txIndex, Err: err}
	}
	didNotWriteNewKeys := b.mvmem.Record(task.txIndex, task.incarnation, endGas, bts.ReadSet(), bts.WriteSet())
	// Superseded data is deliberately not released: the store's stamped
	// read-set list aliases it for the rest of the run.
	b.finalData[task.txIndex].Swap(data)

	if task.incarnation == 0 {
		b.durations[task.txIndex].firstExecution = executionDuration
		b.durations[task.txIndex].firstExecutionFinish = time.Since(b.blockStart)
	} else {
		b.durations[task.txIndex].reExecution += executionDuration
		b.durations[task.txIndex].reExecCount++
	}
	b.durations[task.txIndex].lastExecutionDuration = executionDuration
	trace(TaskTraceFlagOK)
	return wrappedBSTMNote{
		kind:               wrappedBSTMPublished,
		txIndex:            task.txIndex,
		incarnation:        task.incarnation,
		didNotWriteNewKeys: didNotWriteNewKeys,
	}, true, nil
}

// runValidation is DeterministicBlockSTMExecutor.runValidateTask with the
// abort transition replaced by the returned notification. The validation
// reads at the strict cutoff claimGas and does not move the worker's clock,
// so the estimates and the abort notification are stamped at claimGas.
func (b *wrappedBlockSTMBase) runValidation(workerID int, task wrappedBSTMTask, cutoff uint64, waitNs int64) (wrappedBSTMNote, bool, error) {
	traceStartNs := int64(0)
	var traceReads uint64
	if b.tracer != nil {
		traceStartNs = b.tracer.rel()
		traceReads = b.mvmem.RecordedReadCountAt(task.txIndex, cutoff)
	}
	start := time.Now()
	valid := b.mvmem.ValidateReadSetAt(task.txIndex, cutoff, workerID)
	b.durations[task.txIndex].readSetValidation += time.Since(start)
	trace := func(flag string) {
		if b.tracer == nil {
			return
		}
		b.tracer.add(workerID, TaskTrace{
			Kind:        TaskTraceKindValidate,
			TxIndex:     task.txIndex,
			Incarnation: task.incarnation,
			ClaimGas:    cutoff,
			EndGas:      cutoff,
			Reads:       traceReads,
			StartNs:     traceStartNs,
			EndNs:       b.tracer.rel(),
			WaitNs:      waitNs,
			Flag:        flag,
		})
	}
	if valid {
		trace(TaskTraceFlagOK)
		return wrappedBSTMNote{}, false, nil
	}
	if !b.claimAbort(task.txIndex, task.incarnation) {
		trace(TaskTraceFlagStale)
		return wrappedBSTMNote{}, false, nil
	}
	b.mvmem.AppendEstimates(task.txIndex, task.incarnation, cutoff)
	trace(TaskTraceFlagAbort)
	return wrappedBSTMNote{kind: wrappedBSTMAborted, txIndex: task.txIndex, incarnation: task.incarnation}, true, nil
}

// claimAbort reports whether this validation is the first to fail
// (txIndex, incarnation), and if so records it.
func (b *wrappedBlockSTMBase) claimAbort(txIndex int, incarnation uint32) bool {
	m := &b.abortedThrough[txIndex]
	for {
		old := m.Load()
		if old > incarnation {
			return false
		}
		if m.CompareAndSwap(old, incarnation+1) {
			return true
		}
	}
}

var _ Executor = (*WrappedDeterministicBlockSTMExecutor)(nil)
