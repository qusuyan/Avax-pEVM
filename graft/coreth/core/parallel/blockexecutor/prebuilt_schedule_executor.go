package blockexecutor

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ava-labs/libevm/core/types"
)

// TaskKind discriminates the two kinds of scheduled tasks.
type TaskKind uint8

const (
	TaskKindExecute TaskKind = iota
	TaskKindValidate
)

func (k TaskKind) String() string {
	switch k {
	case TaskKindExecute:
		return "Execute"
	case TaskKindValidate:
		return "Validate"
	default:
		return fmt.Sprintf("TaskKind(%d)", uint8(k))
	}
}

// TaskSlot pins a single task to a worker at a given start gas.
type TaskSlot struct {
	Gas      uint64
	WorkerID int
}

// TxPlacement is the schedule's per-transaction record: where to run E(i)
// and where to run V(i).
type TxPlacement struct {
	Execute  TaskSlot
	Validate TaskSlot
}

// Schedule is indexed by transaction index. It contains exactly one
// TxPlacement per transaction, so duplicate / missing / out-of-range-TxIndex
// / wrong-count / unknown-kind cases are impossible by construction.
type Schedule struct {
	Txs []TxPlacement
}

// scheduledTask is the internal per-worker queue entry. WorkerID is implicit
// in the queue index, so it is not stored here.
type scheduledTask struct {
	Kind    TaskKind
	TxIndex int
	Gas     uint64
}

// scheduleTaskRef identifies an offending task inside a ScheduleInvalidError.
type scheduleTaskRef struct {
	Kind     TaskKind
	TxIndex  int
	Gas      uint64
	WorkerID int
}

// ScheduleInvalidError reports a schedule that the prebuilt executor refused
// to honor, either at parse time or at runtime.
type ScheduleInvalidError struct {
	Stage       string           // "parse" or "runtime"
	Reason      string           // human-readable cause
	Task        *scheduleTaskRef // offending task, if any
	Predecessor *scheduleTaskRef // predecessor that violated the rule, if relevant
	ActualPos   uint64           // packed completion position observed at the time of the violation
}

func (e *ScheduleInvalidError) Error() string {
	if e == nil {
		return ""
	}
	base := fmt.Sprintf("schedule invalid at %s: %s", e.Stage, e.Reason)
	if e.Task != nil {
		base += fmt.Sprintf(" (task %s tx=%d gas=%d worker=%d)", e.Task.Kind, e.Task.TxIndex, e.Task.Gas, e.Task.WorkerID)
	}
	if e.Predecessor != nil {
		base += fmt.Sprintf(" (predecessor %s tx=%d gas=%d worker=%d)", e.Predecessor.Kind, e.Predecessor.TxIndex, e.Predecessor.Gas, e.Predecessor.WorkerID)
	}
	return base
}

func taskRefFor(kind TaskKind, txIndex int, slot TaskSlot) *scheduleTaskRef {
	return &scheduleTaskRef{Kind: kind, TxIndex: txIndex, Gas: slot.Gas, WorkerID: slot.WorkerID}
}

// currentSchedule hands a schedule to the prebuilt executor without touching
// Config. Callers Store before invoking the factory; the factory Swap-loads it
// back to nil so concurrent runs cannot share the same value. A deployment
// would carry the schedule in the block; the replay harness
// (tests/reexecute/c) installs each block's stored schedule here instead.
var currentSchedule atomic.Pointer[Schedule]

// SetCurrentSchedule installs the schedule that the next prebuilt-schedule
// executor factory call will consume. Returns the previously installed
// schedule (if any) so test harnesses can save/restore.
func SetCurrentSchedule(s *Schedule) *Schedule {
	return currentSchedule.Swap(s)
}

// takeCurrentSchedule pops the schedule, returning an error if none is set.
func takeCurrentSchedule() (*Schedule, error) {
	s := currentSchedule.Swap(nil)
	if s == nil {
		return nil, &ScheduleInvalidError{Stage: "parse", Reason: "no schedule installed via SetCurrentSchedule"}
	}
	return s, nil
}

// PrebuiltScheduleExecutor consumes a schedule decided ahead of time and
// dispatches tasks per-worker according to it (Rota-Prebuilt; Listing 5 in
// the paper's Appendix C). Each worker runs its tasks in gas order under
// three rules:
//
//   - Rule 1: a task starts exactly at its scheduled gas. The worker
//     fast-forwards its gas clock to the start; if it has already passed the
//     start, the schedule is invalid.
//   - Rule 2: an execution task waits until its worker is the least-gas
//     worker (ties broken by worker ID), so it sees every write published at
//     a lower gas time.
//   - Rule 3: a validation task V(i) runs only after E(i) and V(i-1) have
//     finished at packed (gas, worker) positions no later than its own.
//     parseSchedule checks the scheduled starts; the executor checks the
//     actual finishes.
//
// A violated rule aborts the block with a ScheduleInvalidError unless skip
// mode is on (below). Fit against the per-worker budget is checked when an
// attempt starts: executeTx sizes the transaction's gas pool from the
// executing worker's remaining budget.
//
// Skip mode (SKIP_INVALID and SKIP_FAILED in Listing 5) is off unless
// Config sets one of its two flags:
//
//   - PrebuiltSkipInvalid: a task that fails a runtime schedule check (Rule 1:
//     it starts below its worker's current gas; Rule 3: a predecessor
//     finished after the validation task's position) skips its transaction
//     instead of aborting the block.
//   - PrebuiltSkipFailed: a validation task whose read-set validation fails
//     skips its transaction instead of reexecuting it, so validation never
//     overruns its slot.
//
// A skipped transaction never publishes its writes and runs none of its
// remaining tasks: skipping E(i) drops V(i) too, and a skipped V(i) commits
// nothing. Its receipt is nil. The checks are deterministic, so every
// validator skips the same transactions, and the block's result is that of
// executing the remaining transactions sequentially.
type PrebuiltScheduleExecutor struct {
	cfg          Config
	core         *executorCore
	txMeta       []slotMeta
	txExecData   []slotData
	workerQueues [][]scheduledTask
	// skipped[i] is set once transaction i is skipped and never cleared. A
	// skipped transaction never commits.
	skipped []atomic.Bool
}

func newPrebuiltScheduleExecutor(cfg Config, runtimeCfg *Runtime, schedule *Schedule) (*PrebuiltScheduleExecutor, error) {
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
	queues, err := parseSchedule(schedule, runtimeCfg.Txs, workers)
	if err != nil {
		return nil, err
	}
	return &PrebuiltScheduleExecutor{
		cfg:          cfg,
		core:         core,
		txMeta:       make([]slotMeta, core.txCount()),
		txExecData:   make([]slotData, core.txCount()),
		workerQueues: queues,
		skipped:      make([]atomic.Bool, core.txCount()),
	}, nil
}

// parseSchedule turns the per-tx schedule into one queue per worker, sorted
// by Gas ascending. The structurally-impossible cases (wrong placement count,
// duplicate (Kind, TxIndex), missing placement, out-of-range TxIndex, unknown
// TaskKind) cannot arise from the Schedule shape — only one Execute and one
// Validate slot exist per tx — so the parse-time checks are limited to:
//
//   - WorkerID in [0, workers) (per slot — required to safely index `queues`)
//   - Rule 3 start-gas precondition on packed positions (V(i) > E(i), V(i) > V(i-1))
//
// Overlapping tasks on one worker, including two tasks at the same gas, are
// not rejected at parse time: the later task fails Rule 1 at runtime, because
// the worker has already passed its start. Likewise, per-worker budget checks
// are deferred to runtime, where the gas admission path surfaces the overrun.
func parseSchedule(schedule *Schedule, txs types.Transactions, workers int) ([][]scheduledTask, error) {
	if schedule == nil {
		return nil, &ScheduleInvalidError{Stage: "parse", Reason: "nil schedule"}
	}
	n := len(txs)
	if len(schedule.Txs) != n {
		return nil, &ScheduleInvalidError{
			Stage:  "parse",
			Reason: fmt.Sprintf("schedule has %d tx placements, expected %d", len(schedule.Txs), n),
		}
	}

	queues := make([][]scheduledTask, workers)
	for i := 0; i < n; i++ {
		p := &schedule.Txs[i]
		if err := checkSlotWorker(TaskKindExecute, i, p.Execute, workers); err != nil {
			return nil, err
		}
		if err := checkSlotWorker(TaskKindValidate, i, p.Validate, workers); err != nil {
			return nil, err
		}
		// Rule 3 start-gas precondition on packed positions: V(i) > E(i),
		// and V(i) > V(i-1) for i > 0.
		ePos := workerPositionForGas(p.Execute.Gas, p.Execute.WorkerID)
		vPos := workerPositionForGas(p.Validate.Gas, p.Validate.WorkerID)
		if !(vPos > ePos) {
			return nil, &ScheduleInvalidError{
				Stage:       "parse",
				Reason:      fmt.Sprintf("Validate(tx=%d) start position %d not strictly greater than its Execute predecessor's start position %d", i, vPos, ePos),
				Task:        taskRefFor(TaskKindValidate, i, p.Validate),
				Predecessor: taskRefFor(TaskKindExecute, i, p.Execute),
			}
		}
		if i > 0 {
			prev := &schedule.Txs[i-1].Validate
			prevVPos := workerPositionForGas(prev.Gas, prev.WorkerID)
			if !(vPos > prevVPos) {
				return nil, &ScheduleInvalidError{
					Stage:       "parse",
					Reason:      fmt.Sprintf("Validate(tx=%d) start position %d not strictly greater than Validate(tx=%d) predecessor's start position %d", i, vPos, i-1, prevVPos),
					Task:        taskRefFor(TaskKindValidate, i, p.Validate),
					Predecessor: taskRefFor(TaskKindValidate, i-1, *prev),
				}
			}
		}
		queues[p.Execute.WorkerID] = append(queues[p.Execute.WorkerID], scheduledTask{Kind: TaskKindExecute, TxIndex: i, Gas: p.Execute.Gas})
		queues[p.Validate.WorkerID] = append(queues[p.Validate.WorkerID], scheduledTask{Kind: TaskKindValidate, TxIndex: i, Gas: p.Validate.Gas})
	}
	for w := 0; w < workers; w++ {
		sort.SliceStable(queues[w], func(a, b int) bool {
			return queues[w][a].Gas < queues[w][b].Gas
		})
	}
	return queues, nil
}

func checkSlotWorker(kind TaskKind, txIndex int, slot TaskSlot, workers int) error {
	if slot.WorkerID < 0 || slot.WorkerID >= workers {
		return &ScheduleInvalidError{
			Stage:  "parse",
			Reason: fmt.Sprintf("worker ID %d out of range [0,%d)", slot.WorkerID, workers),
			Task:   taskRefFor(kind, txIndex, slot),
		}
	}
	return nil
}

func (e *PrebuiltScheduleExecutor) Run(ctx context.Context) (RunResult, error) {
	txCount := e.core.txCount()
	if txCount == 0 {
		return RunResult{}, nil
	}
	workers := e.cfg.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}

	var (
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
		var spinNanos int64
		defer wg.Done()
		defer func() {
			totalWorkerNanos.Add(int64(time.Since(workerStart)))
			totalSpinNanos.Add(spinNanos)
			workerDone[workerID].Store(true)
		}()
		workerCtx := WithWorkerID(ctx, workerID)
		queue := e.workerQueues[workerID]

		for _, task := range queue {
			if stop.Load() {
				return
			}
			if err := ctx.Err(); err != nil {
				storeErr(err)
				return
			}

			// Rule 1: advance the worker gas clock to the scheduled start.
			// liveGas equals task.Gas: a worker that has already passed the
			// start fails Rule 1 instead.
			liveGas, skip, err := e.advanceToScheduledStart(workerID, task)
			if err != nil {
				storeErr(err)
				return
			}
			if skip {
				continue
			}

			switch task.Kind {
			case TaskKindExecute:
				// E(i) runs even if V(i) has already skipped tx i: whether
				// this worker sees that skip in time depends on real time,
				// and E(i)'s gas must not. Its result is never committed.
				//
				// Rule 2: wait until least-gas worker. The busy-wait does no tx
				// work, so its whole duration counts as spin-wait.
				spinStart := time.Now()
				err := e.waitUntilLeastGasWorker(ctx, workerID, liveGas, &stop, workerDone)
				spinNanos += int64(time.Since(spinStart))
				if err != nil {
					storeErr(err)
					return
				}
				// Re-check stop: a peer may have stored an error during the
				// wait. Without this we would run a task whose result is no
				// longer relevant and may collide with the aborted run state.
				if stop.Load() {
					return
				}
				if err := e.runExecutionTask(workerCtx, workerID, task.TxIndex, durations, blockStart); err != nil {
					storeErr(err)
					return
				}
			case TaskKindValidate:
				// Rule 3 runtime check: wait for predecessors to complete at a
				// packed position no later than this task's. The busy-wait does
				// no tx work, so its whole duration counts as spin-wait.
				spinStart := time.Now()
				skip, err := e.waitForValidationPredecessors(ctx, workerID, task, liveGas, &stop)
				spinNanos += int64(time.Since(spinStart))
				if err != nil {
					storeErr(err)
					return
				}
				if stop.Load() {
					return
				}
				if skip {
					continue
				}
				if err := e.runValidationTask(workerCtx, workerID, task.TxIndex, receipts, durations, blockStart); err != nil {
					storeErr(err)
					return
				}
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
	committed, skipped := 0, 0
	for i := 0; i < txCount; i++ {
		switch {
		case e.txMeta[i].state.Load() == slotCommitted:
			committed++
		case e.skipped[i].Load():
			skipped++
			// E(i) may have run; its execution data is never committed.
			e.core.releaseExecutionData(e.txExecData[i].data.Swap(nil))
		}
	}
	if committed+skipped != txCount {
		return RunResult{}, fmt.Errorf("executor ended before all txs committed or skipped: committed=%d skipped=%d total=%d", committed, skipped, txCount)
	}
	if err := e.core.writeBack(); err != nil {
		return RunResult{}, err
	}
	return buildRunResult(receipts, durations, txCount, time.Duration(totalWorkerNanos.Load()), time.Duration(totalSpinNanos.Load())), nil
}

func buildRunResult(receipts types.Receipts, durations []slotDurations, txCount int, totalWorkerRunTime, totalSpinWaitTime time.Duration) RunResult {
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
		TotalWorkerRunTime:         totalWorkerRunTime,
		TotalSpinWaitTime:          totalSpinWaitTime,
	}
}

// advanceToScheduledStart implements Rule 1, returning the worker's live gas
// (equal to task.Gas) after the (possibly no-op) advance.
//
//   - task.Gas == current: no-op, proceed at the scheduled gas.
//   - task.Gas > current: fast-forward the worker's top-level gas by the
//     difference. Like every gas-time jump, the advance counts against the
//     worker's budget but adds nothing to any receipt.
//   - task.Gas < current: the worker's previous task already consumed more
//     gas than the schedule predicted (for instance, a validation triggered
//     re-execution). The worker has already published commit/exec boundaries
//     at the higher gas; there is no way to honor the schedule. Return a
//     ScheduleInvalidError, or, under PrebuiltSkipInvalid, skip the task's
//     transaction (skip=true) and leave the worker's clock unchanged.
func (e *PrebuiltScheduleExecutor) advanceToScheduledStart(workerID int, task scheduledTask) (uint64, bool, error) {
	current, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return 0, false, err
	}
	switch {
	case task.Gas == current:
		return current, false, nil
	case task.Gas > current:
		if err := e.core.AddTopLevelGas(workerID, task.Gas-current); err != nil {
			return 0, false, err
		}
		return task.Gas, false, nil
	default:
		skip, err := e.failCheck(task.TxIndex, &ScheduleInvalidError{
			Stage:  "runtime",
			Reason: fmt.Sprintf("worker %d at gas %d cannot run task scheduled to start at lower gas %d (worker has already passed the scheduled start)", workerID, current, task.Gas),
			Task:   &scheduleTaskRef{Kind: task.Kind, TxIndex: task.TxIndex, Gas: task.Gas, WorkerID: workerID},
		})
		return 0, skip, err
	}
}

// failCheck handles a task of txIndex that failed a runtime schedule check
// (check() in Listing 5). Under PrebuiltSkipInvalid it skips the transaction
// and returns true; otherwise it returns invalid, which aborts the block.
func (e *PrebuiltScheduleExecutor) failCheck(txIndex int, invalid *ScheduleInvalidError) (bool, error) {
	if !e.cfg.PrebuiltSkipInvalid {
		return false, invalid
	}
	e.skipped[txIndex].Store(true)
	return true, nil
}

// waitUntilLeastGasWorker implements Rule 2. selfGas is the worker's gas at
// task start, which Rule 1 has set to the scheduled task.Gas.
func (e *PrebuiltScheduleExecutor) waitUntilLeastGasWorker(
	ctx context.Context,
	workerID int,
	selfGas uint64,
	stop *atomic.Bool,
	workerDone []atomic.Bool,
) error {
	for {
		if stop.Load() {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		ok, err := e.isLeastGasWorker(workerID, selfGas, workerDone)
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		runtime.Gosched()
	}
}

func (e *PrebuiltScheduleExecutor) isLeastGasWorker(workerID int, selfGas uint64, workerDone []atomic.Bool) (bool, error) {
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

// waitForValidationPredecessors implements Rule 3's runtime check. Both
// predecessors are observed independently so that whichever lands first can be
// validated against `myPos` without waiting on the other; if either fails, the
// error names the offending predecessor.
//
// It returns skip=true when V(i) must not run: E(i) was skipped, which drops
// the whole transaction, or a check failed under PrebuiltSkipInvalid. The
// prior-validation predecessor is the latest transaction before i that is not
// skipped: a skipped transaction never commits and is never revived. Because
// parsing enforces V(i) > V(i-1), every earlier validation task is scheduled
// before V(i), so V(i) never reads the skip flag of a transaction whose
// validation is scheduled later.
//
// liveGas is the worker's gas at the start of this task, which Rule 1 has
// set to task.Gas.
func (e *PrebuiltScheduleExecutor) waitForValidationPredecessors(
	ctx context.Context,
	workerID int,
	task scheduledTask,
	liveGas uint64,
	stop *atomic.Bool,
) (bool, error) {
	myPos := workerPositionForGas(liveGas, workerID)
	taskRef := &scheduleTaskRef{Kind: task.Kind, TxIndex: task.TxIndex, Gas: liveGas, WorkerID: workerID}
	txIndex := task.TxIndex
	prev := txIndex - 1 // latest non-skipped tx before txIndex; -1 if none
	execChecked := false
	priorValidateChecked := false
	for {
		if stop.Load() {
			return false, nil
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if !execChecked {
			// E(i) either runs or is skipped at its start, never both, so
			// the skip flag here means E(i) never ran and never will.
			if e.skipped[txIndex].Load() {
				return true, nil
			}
			done, pos := e.execCompletionIfDone(txIndex)
			if done {
				// Use <= rather than <, as Listing 5 (execEnd <= start) and
				// Rota-OCC's predecessorCommittedBefore and
				// successorReadyBefore do: a schedule may start V(i) on E(i)'s
				// worker exactly where E(i) ends. Execution stores
				// execCompletionPos and txExecData before it sets the state,
				// so the read is safe.
				if !(pos <= myPos) {
					return e.failCheck(txIndex, &ScheduleInvalidError{
						Stage:     "runtime",
						Reason:    fmt.Sprintf("Execute(tx=%d) finished at position %d, after Validate(tx=%d) at position %d", txIndex, pos, txIndex, myPos),
						Task:      taskRef,
						ActualPos: pos,
					})
				}
				execChecked = true
			}
		}
		if !priorValidateChecked {
			for prev >= 0 && e.skipped[prev].Load() {
				prev--
			}
			if prev < 0 {
				priorValidateChecked = true // no earlier tx to wait on
			} else if done, pos := e.commitCompletionIfDone(prev); done {
				if !(pos <= myPos) {
					return e.failCheck(txIndex, &ScheduleInvalidError{
						Stage:     "runtime",
						Reason:    fmt.Sprintf("Validate(tx=%d) finished commit at position %d, after Validate(tx=%d) at position %d", prev, pos, txIndex, myPos),
						Task:      taskRef,
						ActualPos: pos,
					})
				}
				priorValidateChecked = true
			}
		}
		if execChecked && priorValidateChecked {
			return false, nil
		}
		runtime.Gosched()
	}
}

func (e *PrebuiltScheduleExecutor) execCompletionIfDone(txIndex int) (bool, uint64) {
	if txIndex < 0 || txIndex >= e.core.txCount() {
		return false, 0
	}
	state := e.txMeta[txIndex].state.Load()
	// Execution publishes execCompletionPos before transitioning state to
	// slotReady, slotClaimed, or slotCommitted.
	if state == slotReady || state == slotClaimed || state == slotCommitted {
		return true, e.txMeta[txIndex].execCompletionPos.Load()
	}
	return false, 0
}

func (e *PrebuiltScheduleExecutor) commitCompletionIfDone(txIndex int) (bool, uint64) {
	if txIndex < 0 || txIndex >= e.core.txCount() {
		return false, 0
	}
	if e.txMeta[txIndex].state.Load() != slotCommitted {
		return false, 0
	}
	return true, e.txMeta[txIndex].commitCompletionPos.Load()
}

func (e *PrebuiltScheduleExecutor) runExecutionTask(
	ctx context.Context,
	workerID int,
	txIndex int,
	durations []slotDurations,
	blockStart time.Time,
) error {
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

	workerGas, err = e.core.workerGasConsumed(workerID)
	if err != nil {
		e.core.releaseExecutionData(data)
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	durations[txIndex].firstExecutionRatio = runtimeGasRatio(workerGas-executionStartGas, executionDuration)
	e.txMeta[txIndex].execCompletionPos.Store(workerPositionForGas(workerGas, workerID))
	e.txExecData[txIndex].data.Store(data)
	e.txMeta[txIndex].state.Store(slotReady)
	return nil
}

// refundAttempt credits workerID's budget with the stipend inflation of an
// execution attempt it just ran, as Rota-OCC and Rota-BlockSTM do. The
// worker's budget then depends only on its own tasks, so whether a later
// attempt on this worker fits does not depend on when other workers commit.
func (e *PrebuiltScheduleExecutor) refundAttempt(workerID int, txIndex int, data *txExecutionData) error {
	if err := e.core.refundStipendInflation(workerID, data); err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	return nil
}

// runValidationTask mirrors the algorithmic executor's path but intentionally
// omits the `state.Store(slotReady)` restores on intermediate error branches:
// in the prebuilt model each task is consumed once from a per-worker FIFO and
// any error in this function aborts the run via storeErr/stop, so there is no
// peer or retry that could observe a half-rolled-back state.
func (e *PrebuiltScheduleExecutor) runValidationTask(
	ctx context.Context,
	workerID int,
	txIndex int,
	receipts types.Receipts,
	durations []slotDurations,
	blockStart time.Time,
) error {
	workerGas, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	validationStartGas := workerGas
	data := e.txExecData[txIndex].data.Load()
	if data == nil {
		return &TxIndexedError{Index: txIndex, Err: fmt.Errorf("tx %d ready without execution data", txIndex)}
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
	if !valid && e.cfg.PrebuiltSkipFailed {
		// Skip instead of reexecuting: commit nothing and charge no
		// end-of-task gas. Run releases the execution data.
		e.skipped[txIndex].Store(true)
		return nil
	}
	if !valid {
		reexecutionStartGas := workerGas
		start := time.Now()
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
	}

	writeSetCommitStartGas := workerGas
	writeSetCommitStart := time.Now()
	if data.exec.Err == nil {
		commitGas, err := data.txState.EstimateCommitGas()
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		if err := e.core.AddTopLevelGas(workerID, commitGas); err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		workerGas, err = e.core.workerGasConsumed(workerID)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
	}
	commitVersion := commitVersionForWorkerGas(workerGas, txIndex)
	// The executing worker's EVM checked fit against that worker's own budget
	// when the attempt started, and refundAttempt credited the attempt's
	// stipend inflation when it ended. Commit neither checks nor refunds: by
	// now the executing worker may be running another task, so reading or
	// crediting its budget here would depend on timing.
	result, err := e.core.commitTxWithFitCheck(txIndex, data, commitVersion, workerID, false)
	writeSetCommitDuration := time.Since(writeSetCommitStart)
	e.txExecData[txIndex].data.Store(nil)
	e.core.releaseExecutionData(data)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	if result.Err != nil {
		return &TxIndexedError{Index: txIndex, Err: result.Err}
	}
	durations[txIndex].writeSetCommit = writeSetCommitDuration
	workerGas, err = e.core.workerGasConsumed(workerID)
	if err != nil {
		e.txMeta[txIndex].state.Store(slotCommitted)
		receipts[txIndex] = result.Receipt
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	durations[txIndex].writeSetCommitRatio = runtimeGasRatio(workerGas-writeSetCommitStartGas, writeSetCommitDuration)
	e.txMeta[txIndex].commitCompletionPos.Store(workerPositionForGas(workerGas, workerID))
	e.txMeta[txIndex].state.Store(slotCommitted)
	receipts[txIndex] = result.Receipt
	return nil
}

var _ Executor = (*PrebuiltScheduleExecutor)(nil)
