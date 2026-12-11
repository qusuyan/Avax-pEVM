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
	"github.com/ava-labs/libevm/core/vm"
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
	// ValidationGas is how far each validate task advances its worker's
	// clock: the gas the schedule leaves it before whatever it places next on
	// the worker, and before the next validate task. The executor charges all
	// but the last gas of it as the task starts, before validating, and the
	// last gas once the transaction's writes are committed, so that the writes
	// become visible at the task's start plus ValidationGas. Zero is taken as
	// 1, for schedules laid out before validate tasks were charged more than
	// the last gas; a schedule laid out for ValidationClockGas says so here.
	ValidationGas uint64
}

// ValidationClockGas is the ValidationGas that schedules are laid out with:
// how far a validate task advances its worker's clock.
//
// Validating a transaction's reads and committing its writes took about 10.6µs
// on average when replaying mainnet blocks, over 2,000 gas at the pace of a
// clock that defers gas (see executorCore.splitGasCost). But a block's
// validate tasks run one after another, so their clock gas adds up along the
// block: at that price the chain of them is longer than a full block's span on
// any one worker, and the commits that the block's dependent transactions wait
// for fall behind. Simulating this executor on replayed mainnet blocks, a full
// block took least time at about 700 gas per validate task.
const ValidationClockGas uint64 = 700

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

// currentSchedule is the package-level handoff used by the first-pass
// implementation to feed a schedule into the prebuilt executor without
// touching Config. Callers Store before invoking the factory; the factory
// Swap-loads it back to nil so concurrent runs cannot share the same value.
//
// This is the deferred "schedule plumbing" Open Question in
// doc/prebuilt_schedule_deterministic_executor_design.md.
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
// dispatches tasks per-worker according to it. See
// doc/prebuilt_schedule_deterministic_executor_design.md for the rules.
type PrebuiltScheduleExecutor struct {
	cfg          Config
	core         *executorCore
	txMeta       []slotMeta
	txExecData   []slotData
	workerQueues [][]scheduledTask

	// unabsorbedDeferredGas[w] is the gas that worker w's executions deferred
	// and that no idle span of its schedule has absorbed yet; see
	// absorbDeferredGas. Each entry is only touched by its own worker.
	unabsorbedDeferredGas []uint64

	// validationGas is the schedule's ValidationGas, at least 1.
	validationGas uint64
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
	core.splitGasCost()
	queues, err := parseSchedule(schedule, runtimeCfg.Txs, workers)
	if err != nil {
		return nil, err
	}
	return &PrebuiltScheduleExecutor{
		cfg:                   cfg,
		core:                  core,
		txMeta:                make([]slotMeta, core.txCount()),
		txExecData:            make([]slotData, core.txCount()),
		workerQueues:          queues,
		unabsorbedDeferredGas: make([]uint64, workers),
		validationGas:         max(schedule.ValidationGas, 1),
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
// Same-Gas collisions on a single worker are NOT rejected at parse time:
// after Rule 1's leniency, the second task simply runs at live gas (which
// is necessarily greater than the start gas of the first task on that
// worker), so the schedule's intent of "two tasks at the same gas" silently
// degrades to "the second task runs whenever the first finishes" without
// breaking the run. Likewise, gas-under-per-worker-limit checks are deferred
// to runtime, where the gas admission path surfaces the overrun.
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
			// liveGas is the worker's actual gas after the advance, which may
			// be higher than task.Gas if a prior task over-consumed.
			liveGas, err := e.advanceToScheduledStart(workerID, task)
			if err != nil {
				storeErr(err)
				return
			}

			switch task.Kind {
			case TaskKindExecute:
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
				// strictly lower packed position. The busy-wait does no tx work,
				// so its whole duration counts as spin-wait.
				spinStart := time.Now()
				err := e.waitForValidationPredecessors(ctx, workerID, task, liveGas, &stop)
				spinNanos += int64(time.Since(spinStart))
				if err != nil {
					storeErr(err)
					return
				}
				if stop.Load() {
					return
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
//     difference. The advance is a scheduler-clock adjustment (not a
//     consensus charge), in the same spirit as the algorithmic executor's
//     existing AddTopLevelGas boundary bumps. The idle span it skips absorbs
//     the worker's deferred gas; see absorbDeferredGas.
//   - task.Gas < current: the worker's previous task already consumed more
//     gas than the schedule predicted (for instance, a validation triggered
//     re-execution). The worker has already published commit/exec boundaries
//     at the higher gas; there is no way to honor the schedule. Return a
//     ScheduleInvalidError.
func (e *PrebuiltScheduleExecutor) advanceToScheduledStart(workerID int, task scheduledTask) (uint64, error) {
	current, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return 0, err
	}
	switch {
	case task.Gas == current:
		return current, nil
	case task.Gas > current:
		idleGas := task.Gas - current
		// Absorb before advancing the clock. Remaining gas is read clock first,
		// so in this order the least that anything reading this worker's
		// remaining gas from another goroutine can see is the settled value.
		// The other way round it could see the idle span charged in full on
		// top of the deferred gas the span stands in for. What it can see in
		// between is too much remaining, by at most the absorbed gas.
		if err := e.absorbDeferredGas(workerID, idleGas); err != nil {
			return 0, err
		}
		if err := e.core.AddTopLevelGas(workerID, idleGas); err != nil {
			return 0, err
		}
		return task.Gas, nil
	default:
		return 0, &ScheduleInvalidError{
			Stage:  "runtime",
			Reason: fmt.Sprintf("worker %d at gas %d cannot run task scheduled to start at lower gas %d (worker has already passed the scheduled start)", workerID, current, task.Gas),
			Task:   &scheduleTaskRef{Kind: task.Kind, TxIndex: task.TxIndex, Gas: task.Gas, WorkerID: workerID},
		}
	}
}

// absorbDeferredGas lets an idle span of the worker's schedule, idleGas long,
// that the worker is about to skip stand in for gas that the worker's
// executions deferred.
//
// An execution's deferred gas lowers the worker's gas limit (see
// perWorkerGasAdmission), and skipping an idle span advances the worker's
// clock, which counts against that limit as well. Charging both would count
// the same gas twice whenever the idle span exists only because the schedule
// reserved room for the gas that was then deferred. That is the case for
// every schedule laid out with gas that counts in full what is now deferred (as
// schedules laid out before LOG gas was deferred count LOG, and those laid out
// before intrinsic gas was deferred count all of it): it places the
// next task on a worker after all of the gas the previous one consumes, so
// the worker reaches that task's start short by at least what it deferred. The
// span is therefore refunded up to the worker's unabsorbed deferred gas. For
// such a schedule a worker's remaining gas at the start of each of its tasks
// is then what it was before that gas was deferred.
//
// That equivalence is about gas admission only, and it has limits:
//
//   - A validation task that re-executes its transaction ends at a lower clock
//     than it used to, by what the re-execution deferred. The transaction's
//     commit version is taken from the clock, so its writes become visible to
//     tasks that the schedule placed inside that difference. Schedules laid
//     out on the assumption that nothing re-executes are unaffected.
//   - It assumes vm.AlignSchedulerGasWithExecutionTime is off. With it on, an
//     SSTORE used to advance the clock by its scheduler-accounting gas and
//     count nothing else against the budget; deferral charges its full price.
//
// Deferred gas that no idle span follows stays charged against the limit, as
// in the other executors. A schedule laid out with the deferring clock has no
// such reserved spans, so for it this only ever makes admission more lenient,
// by the idle gas the schedule contains for other reasons.
func (e *PrebuiltScheduleExecutor) absorbDeferredGas(workerID int, idleGas uint64) error {
	absorbed := min(idleGas, e.unabsorbedDeferredGas[workerID])
	if absorbed == 0 {
		return nil
	}
	e.unabsorbedDeferredGas[workerID] -= absorbed
	return e.core.gasAdmission.RefundGas(workerID, absorbed)
}

// waitUntilLeastGasWorker implements Rule 2. selfGas is the worker's live
// gas at task start (after Rule 1's advance), which may exceed the scheduled
// task.Gas if a prior task over-consumed.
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
// liveGas is the worker's effective gas at the start of this task (post
// Rule 1 advance), which may differ from task.Gas if a prior task
// over-consumed.
func (e *PrebuiltScheduleExecutor) waitForValidationPredecessors(
	ctx context.Context,
	workerID int,
	task scheduledTask,
	liveGas uint64,
	stop *atomic.Bool,
) error {
	myPos := workerPositionForGas(liveGas, workerID)
	taskRef := &scheduleTaskRef{Kind: task.Kind, TxIndex: task.TxIndex, Gas: liveGas, WorkerID: workerID}
	txIndex := task.TxIndex
	execChecked := false
	priorValidateChecked := txIndex == 0 // no V(-1) to wait on
	for {
		if stop.Load() {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !execChecked {
			done, pos := e.execCompletionIfDone(txIndex)
			if done {
				// Use <= rather than < to match the algorithmic executor's
				// predecessorCommittedBefore / successorReadyBefore semantics.
				// Same-worker, same-gas handoff (E(i) end gas == V(i) live gas)
				// is the common case after Rule 1 leniency runs validation at
				// live gas; atomic ordering of execCompletionPos/state and
				// txExecData publication ensures the read is safe.
				if !(pos <= myPos) {
					return &ScheduleInvalidError{
						Stage:     "runtime",
						Reason:    fmt.Sprintf("Execute(tx=%d) finished at position %d, after Validate(tx=%d) at position %d", txIndex, pos, txIndex, myPos),
						Task:      taskRef,
						ActualPos: pos,
					}
				}
				execChecked = true
			}
		}
		if !priorValidateChecked {
			done, pos := e.commitCompletionIfDone(txIndex - 1)
			if done {
				if !(pos <= myPos) {
					return &ScheduleInvalidError{
						Stage:     "runtime",
						Reason:    fmt.Sprintf("Validate(tx=%d) finished commit at position %d, after Validate(tx=%d) at position %d", txIndex-1, pos, txIndex, myPos),
						Task:      taskRef,
						ActualPos: pos,
					}
				}
				priorValidateChecked = true
			}
		}
		if execChecked && priorValidateChecked {
			return nil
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

// opLatencyTaskGas is the nominal gas price of an execute task's own work,
// which per-instruction latency profiling records the task's time against;
// see [vm.OpLatencyTask]. An execute task charges no gas of its own, and the
// packer only starts its validate task at least 1 gas after it ends, which
// some policies leave as a 1-gas gap and others fill. A validate task's time
// is recorded against the gas it charges to the worker's clock, the
// schedule's validation gas (see Schedule.ValidationGas). All else that the
// tasks charge is the gas of the transactions they apply, which is profiled
// with them. Gaps between tasks are fast-forwarded before the next task
// starts, outside any task.
//
// This holds only while vm.AlignSchedulerGasWithExecutionTime is false, as it
// is unless a test sets it: otherwise the tasks also charge gas for the state
// they validate and commit, and executeTx pre-charges a different amount.
const opLatencyTaskGas = 1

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
	task := e.core.beginOpLatencyTask(workerID)
	data, err := e.core.executeTx(ctx, workerID, txIndex, startVersion)
	if err != nil {
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	// The task's own timing is left out of its profile.
	task.Pause()
	executionDuration := time.Since(start)
	e.unabsorbedDeferredGas[workerID] += data.deferredGas
	durations[txIndex].firstExecution = executionDuration
	durations[txIndex].lastExecutionDuration = executionDuration
	durations[txIndex].firstExecutionFinish = time.Since(blockStart)
	task.Resume()

	workerGas, err = e.core.workerGasConsumed(workerID)
	if err != nil {
		e.core.releaseExecutionData(data)
		return &TxIndexedError{Index: txIndex, Err: err}
	}
	e.txMeta[txIndex].execCompletionPos.Store(workerPositionForGas(workerGas, workerID))
	e.txExecData[txIndex].data.Store(data)
	// The task ends before it marks the transaction ready (slotReady), after which a
	// validation task may use the transaction's tally, which End adds to.
	task.End(vm.OpLatencyExecuteTask, opLatencyTaskGas, data.exec.OpLatencyRows)
	e.txMeta[txIndex].state.Store(slotReady)
	// Read only once every task has ended.
	durations[txIndex].firstExecutionRatio = runtimeGasRatio(workerGas-executionStartGas, executionDuration)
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
	// Charge the task's validation gas up front, all but the gas that commitTx
	// charges once the writes are committed, so that the commit version, and
	// with it the writes' visibility, lands at the task's start plus
	// validationGas (see Schedule.ValidationGas).
	if upFront := e.validationGas - 1; upFront > 0 {
		if err := e.core.AddTopLevelGas(workerID, upFront); err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		if workerGas, err = e.core.workerGasConsumed(workerID); err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
	}
	validateVersion := commitVersionForWorkerGas(workerGas, txIndex)
	validateStart := time.Now()
	// The task's own timing of its parts, and the bookkeeping that goes with
	// it, is left out of its profile.
	task := e.core.beginOpLatencyTask(workerID)
	valid, err := e.core.validateTx(ctx, txIndex, data, workerID, validateVersion)
	task.Pause()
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
	if !valid {
		reexecutionStartGas := workerGas
		start := time.Now()
		task.Resume()
		reexecData, err := e.core.executeTx(ctx, workerID, txIndex, validateVersion)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		task.Pause()
		reexecutionDuration := time.Since(start)
		e.unabsorbedDeferredGas[workerID] += reexecData.deferredGas
		task.Resume()
		old := e.txExecData[txIndex].data.Swap(reexecData)
		// The re-execution's profile supersedes the first execution's.
		if old != nil && old.exec != nil {
			old.exec.OpLatencyRows.Release()
		}
		e.core.releaseExecutionData(old)
		task.Pause()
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
	task.Resume()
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
	opLatencyRows := data.exec.OpLatencyRows
	result, err := e.core.commitTx(txIndex, data, commitVersion, workerID)
	task.Pause()
	writeSetCommitDuration := time.Since(writeSetCommitStart)
	task.Resume()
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
	e.txMeta[txIndex].commitCompletionPos.Store(workerPositionForGas(workerGas, workerID))
	e.txMeta[txIndex].state.Store(slotCommitted)
	receipts[txIndex] = result.Receipt
	task.End(vm.OpLatencyValidateTask, e.validationGas, opLatencyRows)
	e.core.collectOpLatencyTxRows(workerID, txIndex, opLatencyRows)
	// Read only once every task has ended.
	durations[txIndex].writeSetCommitRatio = runtimeGasRatio(workerGas-writeSetCommitStartGas, writeSetCommitDuration)
	return nil
}

var _ Executor = (*PrebuiltScheduleExecutor)(nil)
