package blockexecutor

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
)

// blockSTMTxStatus mirrors the four transaction statuses of Block-STM
// (Gelashvili et al., PPoPP '23, Algorithm 4): READY_TO_EXECUTE, EXECUTING,
// EXECUTED and ABORTING. Transitions are protected by per-tx mutexes inside
// BlockSTMScheduler.
type blockSTMTxStatus uint8

const (
	blockSTMStatusReady blockSTMTxStatus = iota
	blockSTMStatusExecuting
	blockSTMStatusExecuted
	blockSTMStatusAborting
)

type blockSTMTaskKind uint8

const (
	blockSTMTaskNone blockSTMTaskKind = iota
	blockSTMTaskExecute
	blockSTMTaskValidate
)

type blockSTMTask struct {
	kind        blockSTMTaskKind
	txIndex     int
	incarnation uint32
}

type blockSTMTxEntry struct {
	mu          sync.Mutex
	incarnation uint32
	status      blockSTMTxStatus
	dependents  map[int]struct{}
}

// BlockSTMScheduler implements Block-STM's scheduler (Gelashvili et al.,
// PPoPP '23, Algorithms 4 and 5): the execution_idx/validation_idx cursors
// plus per-transaction status/incarnation/dependent bookkeeping. The
// scheduler operates lock-free on the cursor counters and per-tx mutexes for
// status transitions.
type BlockSTMScheduler struct {
	executionIdx   atomic.Int64
	validationIdx  atomic.Int64
	decreaseCount  atomic.Uint64
	numActiveTasks atomic.Int64
	doneFlag       atomic.Bool

	txCount int
	entries []blockSTMTxEntry

	// maxIncarnations bounds re-executions per transaction. The theoretical
	// per-transaction upper bound in a correct BlockSTM run is txCount^2
	// (adversarial scheduling and write-set morphing can evade the estimate
	// mechanism's suspension); under the estimate discipline the expected
	// bound is O(txCount), and observed re-execution counts on real blocks
	// are single digits. The cap is deliberately set near the practical
	// bound (2*txCount + 64), not the theoretical one: exceeding it almost
	// certainly indicates a validation livelock (a recorded read no
	// re-execution can ever validate), and a false trip costs one clean
	// retry while a missed livelock is an unbounded all-core spin (observed:
	// 2.5 days on mainnet block 26,416,130). Failing loudly converts that
	// into an immediate, attributable block-execution error.
	maxIncarnations uint32
}

func newBlockSTMScheduler(txCount int) *BlockSTMScheduler {
	s := &BlockSTMScheduler{
		txCount:         txCount,
		entries:         make([]blockSTMTxEntry, txCount),
		maxIncarnations: uint32(2*txCount + 64),
	}
	s.executionIdx.Store(0)
	s.validationIdx.Store(int64(txCount))
	return s
}

func (s *BlockSTMScheduler) checkIncarnationBound(txIndex int, incarnation uint32) {
	if incarnation > s.maxIncarnations {
		panic(fmt.Sprintf("block-stm: tx %d reached incarnation %d (cap %d for %d txs) — validation livelock suspected",
			txIndex, incarnation, s.maxIncarnations, s.txCount))
	}
}

func (s *BlockSTMScheduler) decreaseExecutionIdx(target int) {
	for {
		curr := s.executionIdx.Load()
		if curr <= int64(target) {
			break
		}
		if s.executionIdx.CompareAndSwap(curr, int64(target)) {
			break
		}
	}
	s.decreaseCount.Add(1)
}

func (s *BlockSTMScheduler) decreaseValidationIdx(target int) {
	for {
		curr := s.validationIdx.Load()
		if curr <= int64(target) {
			break
		}
		if s.validationIdx.CompareAndSwap(curr, int64(target)) {
			break
		}
	}
	s.decreaseCount.Add(1)
}

// checkDone uses Block-STM's double-read fence (check_done reads decrease_cnt
// before and after the other checks) to avoid declaring completion
// mid-decrease: if decreaseCount is unchanged after observing both cursors
// past the end and zero active tasks, the block is genuinely finished.
func (s *BlockSTMScheduler) checkDone() {
	observed := s.decreaseCount.Load()
	if s.executionIdx.Load() >= int64(s.txCount) &&
		s.validationIdx.Load() >= int64(s.txCount) &&
		s.numActiveTasks.Load() == 0 &&
		observed == s.decreaseCount.Load() {
		s.doneFlag.Store(true)
	}
}

func (s *BlockSTMScheduler) tryExecIncarnateLocked(entry *blockSTMTxEntry) (uint32, bool) {
	if entry.status != blockSTMStatusReady {
		return 0, false
	}
	entry.status = blockSTMStatusExecuting
	return entry.incarnation, true
}

func (s *BlockSTMScheduler) tryExecIncarnate(txIndex int) (uint32, bool) {
	entry := &s.entries[txIndex]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return s.tryExecIncarnateLocked(entry)
}

func (s *BlockSTMScheduler) tryValidateIncarnate(txIndex int) (uint32, bool) {
	entry := &s.entries[txIndex]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.status != blockSTMStatusExecuted {
		return 0, false
	}
	return entry.incarnation, true
}

func (s *BlockSTMScheduler) nextVersionToExecute() (int, uint32, bool) {
	if s.executionIdx.Load() >= int64(s.txCount) {
		s.checkDone()
		return 0, 0, false
	}
	s.numActiveTasks.Add(1)
	idx := int(s.executionIdx.Add(1) - 1)
	if idx >= s.txCount {
		s.numActiveTasks.Add(-1)
		s.checkDone()
		return idx, 0, false
	}
	if inc, ok := s.tryExecIncarnate(idx); ok {
		return idx, inc, true
	}
	s.numActiveTasks.Add(-1)
	return idx, 0, false
}

func (s *BlockSTMScheduler) nextVersionToValidate() (int, uint32, bool) {
	if s.validationIdx.Load() >= int64(s.txCount) {
		s.checkDone()
		return 0, 0, false
	}
	s.numActiveTasks.Add(1)
	idx := int(s.validationIdx.Add(1) - 1)
	if idx >= s.txCount {
		s.numActiveTasks.Add(-1)
		s.checkDone()
		return idx, 0, false
	}
	if inc, ok := s.tryValidateIncarnate(idx); ok {
		return idx, inc, true
	}
	s.numActiveTasks.Add(-1)
	return idx, 0, false
}

// nextTask prefers validation over execution to drain blocked successors as
// soon as a predecessor publishes. Returns (task, true) when work is
// available; (_, false) when stop is set, when ctx has been cancelled, or
// when both cursors have advanced past the block and no active task remains.
func (s *BlockSTMScheduler) nextTask(ctx context.Context, stop *atomic.Bool) (blockSTMTask, bool) {
	for {
		if stop.Load() {
			return blockSTMTask{}, false
		}
		if err := ctx.Err(); err != nil {
			return blockSTMTask{}, false
		}
		if idx, inc, ok := s.nextVersionToValidate(); ok {
			return blockSTMTask{kind: blockSTMTaskValidate, txIndex: idx, incarnation: inc}, true
		}
		if idx, inc, ok := s.nextVersionToExecute(); ok {
			return blockSTMTask{kind: blockSTMTaskExecute, txIndex: idx, incarnation: inc}, true
		}
		if s.doneFlag.Load() {
			return blockSTMTask{}, false
		}
		runtime.Gosched()
	}
}

// addDependency registers txIndex as a dependent of blockingTxIndex if the
// latter has not yet finished executing. It returns true when blockingTxIndex
// is still pending and the caller should wait. When the blocker has already
// transitioned to Executed, the call is a no-op and the caller must retry.
func (s *BlockSTMScheduler) addDependency(txIndex, blockingTxIndex int) bool {
	if blockingTxIndex >= txIndex {
		panic(fmt.Sprintf("block-stm: dependency cycle between tx %d and %d", txIndex, blockingTxIndex))
	}
	blocker := &s.entries[blockingTxIndex]
	blocker.mu.Lock()
	defer blocker.mu.Unlock()
	if blocker.status == blockSTMStatusExecuted {
		return false
	}
	dep := &s.entries[txIndex]
	dep.mu.Lock()
	defer dep.mu.Unlock()
	dep.status = blockSTMStatusAborting
	if blocker.dependents == nil {
		blocker.dependents = make(map[int]struct{})
	}
	blocker.dependents[txIndex] = struct{}{}
	return true
}

// finishExecution publishes the result of a completed execution and decides
// what comes next. It clears any dependents the producing transaction had
// blocked, lowers the validation cursor when later transactions might depend
// on the new write set, and returns a follow-up task when one is naturally
// continuable on the same worker (re-validating just this transaction when
// no new keys were written).
func (s *BlockSTMScheduler) finishExecution(txIndex int, incarnation uint32, didNotWriteNewKeys bool) (blockSTMTask, bool) {
	entry := &s.entries[txIndex]
	entry.mu.Lock()
	if entry.incarnation != incarnation {
		entry.mu.Unlock()
		panic(fmt.Sprintf("block-stm: tx %d finished execution at incarnation %d but scheduler tracks %d", txIndex, incarnation, entry.incarnation))
	}
	entry.status = blockSTMStatusExecuted
	dependents := entry.dependents
	entry.dependents = nil
	entry.mu.Unlock()

	minDep := -1
	for dep := range dependents {
		if minDep < 0 || dep < minDep {
			minDep = dep
		}
		depEntry := &s.entries[dep]
		depEntry.mu.Lock()
		depEntry.incarnation++
		depEntry.status = blockSTMStatusReady
		depIncarnation := depEntry.incarnation
		depEntry.mu.Unlock()
		s.checkIncarnationBound(dep, depIncarnation)
	}
	if minDep >= 0 {
		s.decreaseExecutionIdx(minDep)
	}

	if s.validationIdx.Load() > int64(txIndex) {
		if didNotWriteNewKeys {
			return blockSTMTask{kind: blockSTMTaskValidate, txIndex: txIndex, incarnation: incarnation}, true
		}
		s.decreaseValidationIdx(txIndex)
	}
	return blockSTMTask{}, false
}

// tryValidationAbort attempts the Executed→Aborting transition for a failed
// validation. Returns false when the incarnation already moved on (e.g. the
// transaction was re-executed concurrently).
func (s *BlockSTMScheduler) tryValidationAbort(txIndex int, incarnation uint32) bool {
	entry := &s.entries[txIndex]
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.incarnation != incarnation || entry.status != blockSTMStatusExecuted {
		return false
	}
	entry.status = blockSTMStatusAborting
	return true
}

// finishValidationAbort moves an aborted transaction back to Ready and bumps
// its incarnation. It also drops the validation cursor past txIndex so the
// transaction will be revalidated once its replacement publish completes.
// Returns a follow-up Execute task if the same worker can immediately pick the
// re-execution up.
func (s *BlockSTMScheduler) finishValidationAbort(txIndex int, prevIncarnation uint32) (blockSTMTask, bool) {
	entry := &s.entries[txIndex]
	entry.mu.Lock()
	if prevIncarnation > entry.incarnation {
		entry.incarnation = prevIncarnation
	}
	entry.incarnation++
	entry.status = blockSTMStatusReady
	newIncarnation := entry.incarnation

	s.decreaseValidationIdx(txIndex + 1)

	if s.executionIdx.Load() > int64(txIndex) {
		inc, ok := s.tryExecIncarnateLocked(entry)
		entry.mu.Unlock()
		// Checked after unlock: a panic under a held entry mutex would strand
		// workers in tryExecIncarnate instead of letting them observe stop.
		s.checkIncarnationBound(txIndex, newIncarnation)
		if ok {
			return blockSTMTask{kind: blockSTMTaskExecute, txIndex: txIndex, incarnation: inc}, true
		}
		return blockSTMTask{}, false
	}
	entry.mu.Unlock()
	s.checkIncarnationBound(txIndex, newIncarnation)
	return blockSTMTask{}, false
}

// blockSTMTxAccessor is the minimal subset of BaseTxnState (and, by
// embedding, DeltaTxnState) that the BlockSTM executor needs to publish a
// completed execution attempt. Pinning to the accessor keeps the executor
// agnostic to whether the TxnState is the absolute-only base variant or the
// delta-aware variant.
type blockSTMTxAccessor interface {
	ReadSet() *parallel.TxReadSet
	WriteSet() *parallel.TxWriteSet
	TxHash() common.Hash
	GetLogs(hash common.Hash, blockNumber uint64, blockHash common.Hash) []*types.Log
	Preimages() map[common.Hash][]byte
	TakePendingDep() (int, bool)
}

// BlockSTMExecutor implements Block-STM (Gelashvili et al., PPoPP '23). The
// underlying block state aggregates Set/Delta entries so the executor itself
// is delta-agnostic.
type BlockSTMExecutor struct {
	cfg       Config
	core      *executorCore
	mvmem     *parallel.StateDBBlockSTMBlockState
	scheduler *BlockSTMScheduler
	workers   int
	finalData []atomic.Pointer[txExecutionData]

	// tracer collects per-task time traces when
	// CORETH_PARALLEL_TASK_TRACE_FILE is set; nil otherwise (see
	// task_trace.go). Purely observational. BlockSTM has no per-worker gas
	// clock, so ClaimGas/EndGas are zero in its trace rows.
	tracer *taskTracer
}

func newBlockSTMExecutor(cfg Config, runtimeCfg *Runtime) (*BlockSTMExecutor, error) {
	mvmem, ok := runtimeCfg.BlockState.(*parallel.StateDBBlockSTMBlockState)
	if !ok {
		return nil, fmt.Errorf("block-stm executor requires *parallel.StateDBBlockSTMBlockState block state, got %T", runtimeCfg.BlockState)
	}
	if runtimeCfg.TxnStateFactory == nil {
		return nil, fmt.Errorf("block-stm executor requires a non-nil TxnState factory")
	}
	// Both BaseTxnState and DeltaTxnState are supported; the block state
	// aggregates Set/Delta entries via mergeBalanceWrites at read and
	// finalization time (see aggregateBalanceBefore and
	// foldBalanceForFinalization).
	workers := cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers <= 0 {
			workers = 1
		}
	}
	core, err := newExecutorCore(runtimeCfg, workers, newSharedGasAdmission(runtimeCfg.BlockGasLimit))
	if err != nil {
		return nil, err
	}
	return &BlockSTMExecutor{
		cfg:       cfg,
		core:      core,
		mvmem:     mvmem,
		scheduler: newBlockSTMScheduler(core.txCount()),
		workers:   workers,
		finalData: make([]atomic.Pointer[txExecutionData], core.txCount()),
	}, nil
}

func (e *BlockSTMExecutor) Run(ctx context.Context) (RunResult, error) {
	txCount := e.core.txCount()
	if txCount == 0 {
		return RunResult{}, nil
	}
	workers := e.workers

	durations := make([]slotDurations, txCount)
	blockStart := time.Now()
	e.tracer = newTaskTracerIfEnabled(workers, txCount, func() int64 { return int64(time.Since(blockStart)) })
	var (
		runErr           atomic.Pointer[error]
		stop             atomic.Bool
		wg               sync.WaitGroup
		totalWorkerNanos atomic.Int64
	)
	storeErr := func(err error) {
		if err == nil {
			return
		}
		errCopy := err
		runErr.CompareAndSwap(nil, &errCopy)
		stop.Store(true)
	}

	worker := func(workerID int) {
		// inFlight tracks whether this worker currently owns an active-task
		// slot acquired from the scheduler. We must release it on EVERY exit
		// path — including panics and error returns — or checkDone will spin
		// forever waiting for the counter to reach zero. The defer ensures
		// that even an unanticipated panic does not strand the scheduler.
		var inFlight bool
		workerStart := time.Now()
		defer func() {
			if inFlight {
				e.scheduler.numActiveTasks.Add(-1)
			}
			if r := recover(); r != nil {
				storeErr(fmt.Errorf("block-stm: worker %d panicked: %v", workerID, r))
			}
			totalWorkerNanos.Add(int64(time.Since(workerStart)))
			wg.Done()
		}()
		workerCtx := WithWorkerID(ctx, workerID)
		var pending blockSTMTask
		havePending := false
		for {
			if stop.Load() {
				return
			}
			if err := ctx.Err(); err != nil {
				storeErr(err)
				return
			}

			var task blockSTMTask
			var waitNs int64
			if havePending {
				task = pending
				havePending = false
			} else {
				spinStart := time.Now()
				next, ok := e.scheduler.nextTask(ctx, &stop)
				waitNs = int64(time.Since(spinStart))
				if !ok {
					return
				}
				task = next
				inFlight = true
			}

			var followUp blockSTMTask
			var hasFollowUp bool
			var err error
			switch task.kind {
			case blockSTMTaskExecute:
				followUp, hasFollowUp, err = e.runExecuteTask(workerCtx, workerID, task, durations, blockStart, waitNs)
			case blockSTMTaskValidate:
				followUp, hasFollowUp, err = e.runValidateTask(workerID, task, waitNs)
			default:
				err = fmt.Errorf("block-stm: unknown task kind %d", task.kind)
			}
			if err != nil {
				storeErr(&TxIndexedError{Index: task.txIndex, Err: err})
				return
			}
			if hasFollowUp {
				pending = followUp
				havePending = true
			} else {
				e.scheduler.numActiveTasks.Add(-1)
				inFlight = false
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

	if e.mvmem.HasEstimates() {
		return RunResult{}, fmt.Errorf("block-stm: estimates remain after scheduler completion")
	}

	receipts := make(types.Receipts, txCount)
	cumulativeGas := uint64(0)
	firstExecutionTimes := make([]time.Duration, txCount)
	firstExecFinish := time.Duration(0)
	reexecutionTimes := make([]time.Duration, txCount)
	reexecCounts := make([]int64, txCount)
	lastExecTimes := make([]time.Duration, txCount)
	for i := 0; i < txCount; i++ {
		data := e.finalData[i].Load()
		if data == nil {
			return RunResult{}, fmt.Errorf("block-stm: tx %d has no committed execution data", i)
		}
		if data.exec == nil {
			return RunResult{}, fmt.Errorf("block-stm: tx %d has no execution result", i)
		}
		// A consensus-level ApplyMessage error in a FINAL incarnation must
		// fail the block, matching executorCore.commitTx. Building a
		// Status=Successful, GasUsed=0 receipt here instead lets the block
		// limp on to a downstream "invalid gas used" verify failure that
		// hides which tx broke and why (observed on mainnet block
		// 65,886,135: total gas short by exactly one tx).
		if data.exec.Err != nil {
			return RunResult{}, &TxIndexedError{Index: i, Err: fmt.Errorf("block-stm: final incarnation failed: %w", data.exec.Err)}
		}
		cumulativeGas += data.exec.GasUsed
		// BlockSTM does not call the per-tx commit path that subtracts from the
		// shared gas admission, so the only place we can enforce the block gas
		// limit is here at finalization. The other executors enforce it
		// per-tx at commit time; matching the cumulative cap is the minimal
		// safety net for this baseline.
		if cumulativeGas > e.core.runtime.BlockGasLimit {
			return RunResult{}, &TxIndexedError{Index: i, Err: fmt.Errorf("block-stm: cumulative gas %d exceeds block gas limit %d", cumulativeGas, e.core.runtime.BlockGasLimit)}
		}
		receipt := e.core.runtime.BuildReceipt(i, data.txState, data.exec, cumulativeGas)
		receipts[i] = receipt
		firstExecutionTimes[i] = durations[i].firstExecution
		if durations[i].firstExecutionFinish > firstExecFinish {
			firstExecFinish = durations[i].firstExecutionFinish
		}
		reexecutionTimes[i] = durations[i].reExecution
		reexecCounts[i] = durations[i].reExecCount
		lastExecTimes[i] = durations[i].lastExecutionDuration
	}

	if err := e.core.writeBack(); err != nil {
		return RunResult{}, err
	}

	return RunResult{
		Receipts:            receipts,
		FirstExecutionTimes: firstExecutionTimes,
		FirstExecFinish:     firstExecFinish,
		ReexecutionTimes:    reexecutionTimes,
		ReexecCounts:        reexecCounts,
		LastExecutionTimes:  lastExecTimes,
		TotalWorkerRunTime:  time.Duration(totalWorkerNanos.Load()),
		TaskTraces:          e.tracer.merge(),
	}, nil
}

// runExecuteTask handles a single Execute claim. It runs the user's executor,
// catches estimate-dependency reads via the txState's pendingDep field,
// publishes the read+write set on success, and returns any follow-up task
// produced by the scheduler.
func (e *BlockSTMExecutor) runExecuteTask(ctx context.Context, workerID int, task blockSTMTask, durations []slotDurations, blockStart time.Time, waitNs int64) (blockSTMTask, bool, error) {
	traceStartNs := int64(0)
	if e.tracer != nil {
		traceStartNs = e.tracer.rel()
	}
	start := time.Now()
	snapshot := parallel.BlockSTMSnapshotVersion(task.txIndex)
	data, err := e.core.executeTx(ctx, workerID, task.txIndex, snapshot)
	if err != nil {
		return blockSTMTask{}, false, err
	}
	executionDuration := time.Since(start)

	// Both BaseTxnState and DeltaTxnState (which embeds *BaseTxnState) satisfy
	// blockSTMTxAccessor. Pin to the small accessor interface so the executor
	// is agnostic to the txn state variant.
	bts, ok := data.txState.(blockSTMTxAccessor)
	if !ok {
		return blockSTMTask{}, false, fmt.Errorf("block-stm: tx %d returned %T; expected a TxnState exposing ReadSet/WriteSet/Preimages", task.txIndex, data.txState)
	}

	if blockingTx, blocked := bts.TakePendingDep(); blocked {
		// Drop the speculative attempt: an earlier transaction's writes are
		// estimates so the read set we just collected may be wrong. Re-drive
		// after the blocker publishes.
		if e.tracer != nil {
			gasUsed := uint64(0)
			if data.exec != nil {
				gasUsed = data.exec.GasUsed
			}
			e.tracer.add(workerID, TaskTrace{
				Kind:        TaskTraceKindExecute,
				TxIndex:     task.txIndex,
				Incarnation: task.incarnation,
				GasUsed:     gasUsed,
				StartNs:     traceStartNs,
				EndNs:       e.tracer.rel(),
				WaitNs:      waitNs,
				Flag:        TaskTraceFlagBlocked,
			})
		}
		e.core.releaseExecutionData(data)
		if e.scheduler.addDependency(task.txIndex, blockingTx) {
			return blockSTMTask{}, false, nil
		}
		// The blocker raced and is already executed; immediately retry.
		return blockSTMTask{kind: blockSTMTaskExecute, txIndex: task.txIndex, incarnation: task.incarnation}, true, nil
	}

	// Stage logs/preimages first so a Record success is never observed without
	// its side-effects also being staged. AddLogs/AddPreimages only fail on a
	// caller error (txIndex out of range), but ordering keeps the invariant
	// even if that ever changes.
	logs := bts.GetLogs(bts.TxHash(), 0, common.Hash{})
	if err := e.mvmem.AddLogs(task.txIndex, workerID, logs); err != nil {
		return blockSTMTask{}, false, err
	}
	if err := e.mvmem.AddPreimages(task.txIndex, workerID, bts.Preimages()); err != nil {
		return blockSTMTask{}, false, err
	}

	didNotWriteNewKeys := e.mvmem.Record(task.txIndex, task.incarnation, bts.ReadSet(), bts.WriteSet())

	// Swap finalData. We deliberately do NOT recycle the previous incarnation's
	// txState through the pool: validation may still hold a pointer to its
	// recorded read set, and Reset would race with the validating worker's map
	// iteration. The previous data becomes garbage and GC reclaims it.
	e.finalData[task.txIndex].Swap(data)

	if task.incarnation == 0 {
		durations[task.txIndex].firstExecution = executionDuration
		durations[task.txIndex].firstExecutionFinish = time.Since(blockStart)
	} else {
		durations[task.txIndex].reExecution += executionDuration
		durations[task.txIndex].reExecCount++
	}
	// Record this incarnation's execution duration. Executions of a given tx are
	// serialized, so the last write here is the final (committed) incarnation's
	// duration.
	durations[task.txIndex].lastExecutionDuration = executionDuration

	if e.tracer != nil {
		gasUsed := uint64(0)
		if data.exec != nil {
			gasUsed = data.exec.GasUsed
		}
		e.tracer.add(workerID, TaskTrace{
			Kind:        TaskTraceKindExecute,
			TxIndex:     task.txIndex,
			Incarnation: task.incarnation,
			GasUsed:     gasUsed,
			StartNs:     traceStartNs,
			EndNs:       e.tracer.rel(),
			WaitNs:      waitNs,
			Flag:        TaskTraceFlagOK,
		})
	}

	follow, ok := e.scheduler.finishExecution(task.txIndex, task.incarnation, didNotWriteNewKeys)
	return follow, ok, nil
}

// runValidateTask validates a previously-executed incarnation's read set. On
// failure it converts that incarnation's writes into estimates and asks the
// scheduler to schedule re-execution.
func (e *BlockSTMExecutor) runValidateTask(workerID int, task blockSTMTask, waitNs int64) (blockSTMTask, bool, error) {
	traceStartNs := int64(0)
	if e.tracer != nil {
		traceStartNs = e.tracer.rel()
	}
	traceValidate := func(flag string) {
		if e.tracer == nil {
			return
		}
		e.tracer.add(workerID, TaskTrace{
			Kind:        TaskTraceKindValidate,
			TxIndex:     task.txIndex,
			Incarnation: task.incarnation,
			StartNs:     traceStartNs,
			EndNs:       e.tracer.rel(),
			WaitNs:      waitNs,
			Flag:        flag,
		})
	}
	valid := e.mvmem.ValidateReadSetAt(task.txIndex, 0)
	if valid {
		traceValidate(TaskTraceFlagOK)
		return blockSTMTask{}, false, nil
	}
	if !e.scheduler.tryValidationAbort(task.txIndex, task.incarnation) {
		traceValidate(TaskTraceFlagStale)
		return blockSTMTask{}, false, nil
	}
	prev := e.mvmem.ConvertWritesToEstimates(task.txIndex)
	follow, ok := e.scheduler.finishValidationAbort(task.txIndex, prev)
	traceValidate(TaskTraceFlagAbort)
	return follow, ok, nil
}

var _ Executor = (*BlockSTMExecutor)(nil)
