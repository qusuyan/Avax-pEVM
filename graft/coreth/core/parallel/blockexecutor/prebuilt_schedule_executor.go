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

// TaskKind discriminates the two kinds of placement entries in a schedule.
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

// TaskPlacement is one entry in a Schedule. It names the worker that should
// run the task and the worker gas at which that worker should start it.
type TaskPlacement struct {
	Kind     TaskKind
	TxIndex  int
	Gas      uint64
	WorkerID int
}

// Schedule is an ordered list of task placements covering every task in the
// block exactly once (one Execute and one Validate per transaction).
type Schedule struct {
	Placements []TaskPlacement
}

// ScheduleInvalidError reports a schedule that the prebuilt executor refused
// to honor, either at parse time or at runtime.
type ScheduleInvalidError struct {
	Stage        string         // "parse" or "runtime"
	Reason       string         // human-readable cause
	Task         *TaskPlacement // offending placement, if any
	Predecessor  *TaskPlacement // predecessor that violated the rule, if relevant
	ActualGas    uint64         // worker gas observed at the time of the violation
	ActualPos    uint64         // packed completion position observed at the time of the violation
	RequestedGas uint64         // gas the schedule requested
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
	workerQueues [][]TaskPlacement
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
	queues, err := parseSchedule(schedule, runtimeCfg.Txs, workers, runtimeCfg.BlockGasLimit)
	if err != nil {
		return nil, err
	}
	return &PrebuiltScheduleExecutor{
		cfg:          cfg,
		core:         core,
		txMeta:       make([]slotMeta, core.txCount()),
		txExecData:   make([]slotData, core.txCount()),
		workerQueues: queues,
	}, nil
}

// parseSchedule validates well-formedness (per design Liveness And Error
// Surfaces, case 1) and returns one queue per worker, each sorted by Gas
// ascending. It rejects ill-formed schedules before any worker starts.
func parseSchedule(schedule *Schedule, txs types.Transactions, workers int, perWorkerGasLimit uint64) ([][]TaskPlacement, error) {
	if schedule == nil {
		return nil, &ScheduleInvalidError{Stage: "parse", Reason: "nil schedule"}
	}
	n := len(txs)
	want := 2 * n
	if len(schedule.Placements) != want {
		return nil, &ScheduleInvalidError{
			Stage:  "parse",
			Reason: fmt.Sprintf("schedule has %d placements, expected %d (2*N for N=%d txs)", len(schedule.Placements), want, n),
		}
	}

	// (Kind, TxIndex) must appear exactly once. Track index of the matching
	// placement so we can range over it later for the start-gas precondition.
	executeIdx := make([]int, n)
	validateIdx := make([]int, n)
	for i := range executeIdx {
		executeIdx[i] = -1
		validateIdx[i] = -1
	}

	for i := range schedule.Placements {
		p := &schedule.Placements[i]
		if p.WorkerID < 0 || p.WorkerID >= workers {
			return nil, &ScheduleInvalidError{
				Stage:  "parse",
				Reason: fmt.Sprintf("worker ID %d out of range [0,%d)", p.WorkerID, workers),
				Task:   placementCopy(p),
			}
		}
		if p.TxIndex < 0 || p.TxIndex >= n {
			return nil, &ScheduleInvalidError{
				Stage:  "parse",
				Reason: fmt.Sprintf("tx index %d out of range [0,%d)", p.TxIndex, n),
				Task:   placementCopy(p),
			}
		}
		// Start-gas fit-under-limit check.
		if p.Gas >= perWorkerGasLimit {
			return nil, &ScheduleInvalidError{
				Stage:        "parse",
				Reason:       fmt.Sprintf("start gas %d not below per-worker gas limit %d", p.Gas, perWorkerGasLimit),
				Task:         placementCopy(p),
				RequestedGas: p.Gas,
			}
		}
		// Conservative end-gas check. The task may charge up to tx.Gas() of
		// scheduler gas before finishing, so the worst-case end gas must also
		// fit under the per-worker gas limit.
		txGasLimit := txs[p.TxIndex].Gas()
		endGas, overflow := addCheckOverflow(p.Gas, txGasLimit)
		if overflow || endGas >= perWorkerGasLimit {
			return nil, &ScheduleInvalidError{
				Stage:        "parse",
				Reason:       fmt.Sprintf("start gas %d + tx.Gas() %d = %d not below per-worker gas limit %d", p.Gas, txGasLimit, endGas, perWorkerGasLimit),
				Task:         placementCopy(p),
				RequestedGas: p.Gas,
			}
		}

		switch p.Kind {
		case TaskKindExecute:
			if executeIdx[p.TxIndex] != -1 {
				return nil, &ScheduleInvalidError{
					Stage:  "parse",
					Reason: fmt.Sprintf("duplicate Execute placement for tx %d", p.TxIndex),
					Task:   placementCopy(p),
				}
			}
			executeIdx[p.TxIndex] = i
		case TaskKindValidate:
			if validateIdx[p.TxIndex] != -1 {
				return nil, &ScheduleInvalidError{
					Stage:  "parse",
					Reason: fmt.Sprintf("duplicate Validate placement for tx %d", p.TxIndex),
					Task:   placementCopy(p),
				}
			}
			validateIdx[p.TxIndex] = i
		default:
			return nil, &ScheduleInvalidError{
				Stage:  "parse",
				Reason: fmt.Sprintf("unknown task kind %d", uint8(p.Kind)),
				Task:   placementCopy(p),
			}
		}
	}
	for i := 0; i < n; i++ {
		if executeIdx[i] == -1 {
			return nil, &ScheduleInvalidError{Stage: "parse", Reason: fmt.Sprintf("missing Execute placement for tx %d", i)}
		}
		if validateIdx[i] == -1 {
			return nil, &ScheduleInvalidError{Stage: "parse", Reason: fmt.Sprintf("missing Validate placement for tx %d", i)}
		}
	}

	// Rule 3 start-gas precondition, evaluated against packed positions so
	// gas ties are broken by smaller worker ID.
	for i := 0; i < n; i++ {
		vp := &schedule.Placements[validateIdx[i]]
		ep := &schedule.Placements[executeIdx[i]]
		vPos := workerPositionForGas(vp.Gas, vp.WorkerID)
		ePos := workerPositionForGas(ep.Gas, ep.WorkerID)
		if !(vPos > ePos) {
			return nil, &ScheduleInvalidError{
				Stage:       "parse",
				Reason:      fmt.Sprintf("Validate(tx=%d) start position %d not strictly greater than its Execute predecessor's start position %d", i, vPos, ePos),
				Task:        placementCopy(vp),
				Predecessor: placementCopy(ep),
			}
		}
		if i > 0 {
			prevV := &schedule.Placements[validateIdx[i-1]]
			prevVPos := workerPositionForGas(prevV.Gas, prevV.WorkerID)
			if !(vPos > prevVPos) {
				return nil, &ScheduleInvalidError{
					Stage:       "parse",
					Reason:      fmt.Sprintf("Validate(tx=%d) start position %d not strictly greater than Validate(tx=%d) predecessor's start position %d", i, vPos, i-1, prevVPos),
					Task:        placementCopy(vp),
					Predecessor: placementCopy(prevV),
				}
			}
		}
	}

	// Partition into per-worker queues; sort each by Gas ascending; reject
	// same-Gas collisions on a single worker.
	queues := make([][]TaskPlacement, workers)
	for i := range schedule.Placements {
		p := schedule.Placements[i]
		queues[p.WorkerID] = append(queues[p.WorkerID], p)
	}
	for w := 0; w < workers; w++ {
		sort.SliceStable(queues[w], func(a, b int) bool {
			return queues[w][a].Gas < queues[w][b].Gas
		})
		for k := 1; k < len(queues[w]); k++ {
			if queues[w][k].Gas == queues[w][k-1].Gas {
				return nil, &ScheduleInvalidError{
					Stage:       "parse",
					Reason:      fmt.Sprintf("worker %d has two placements at the same start gas %d", w, queues[w][k].Gas),
					Task:        placementCopy(&queues[w][k]),
					Predecessor: placementCopy(&queues[w][k-1]),
				}
			}
		}
	}
	return queues, nil
}

func placementCopy(p *TaskPlacement) *TaskPlacement {
	if p == nil {
		return nil
	}
	c := *p
	return &c
}

func addCheckOverflow(a, b uint64) (uint64, bool) {
	s := a + b
	if s < a {
		return 0, true
	}
	return s, false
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
		runErr     atomic.Pointer[error]
		stop       atomic.Bool
		wg         sync.WaitGroup
		workerDone = make([]atomic.Bool, workers)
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
		defer func() { workerDone[workerID].Store(true) }()
		workerCtx := WithWorkerID(ctx, workerID)
		queue := e.workerQueues[workerID]

		for _, placement := range queue {
			if stop.Load() {
				return
			}
			if err := ctx.Err(); err != nil {
				storeErr(err)
				return
			}

			// Rule 1: advance the worker gas clock to the scheduled start.
			if err := e.advanceToScheduledStart(workerID, &placement); err != nil {
				storeErr(err)
				return
			}

			switch placement.Kind {
			case TaskKindExecute:
				// Rule 2: wait until least-gas worker.
				if err := e.waitUntilLeastGasWorker(ctx, workerID, &placement, &stop, workerDone); err != nil {
					storeErr(err)
					return
				}
				// Re-check stop: a peer may have stored an error during the
				// wait. Without this we would run a task whose result is no
				// longer relevant and may collide with the aborted run state.
				if stop.Load() {
					return
				}
				if err := e.runExecutionTask(workerCtx, workerID, placement.TxIndex, durations, blockStart); err != nil {
					storeErr(err)
					return
				}
			case TaskKindValidate:
				// Rule 3 runtime check: wait for predecessors to complete at a
				// strictly lower packed position.
				if err := e.waitForValidationPredecessors(ctx, workerID, &placement, &stop); err != nil {
					storeErr(err)
					return
				}
				if stop.Load() {
					return
				}
				if err := e.runValidationTask(workerCtx, workerID, placement.TxIndex, receipts, durations, blockStart); err != nil {
					storeErr(err)
					return
				}
			default:
				storeErr(&ScheduleInvalidError{
					Stage:  "runtime",
					Reason: fmt.Sprintf("unknown task kind %d", uint8(placement.Kind)),
					Task:   placementCopy(&placement),
				})
				return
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
	return buildRunResult(receipts, durations, txCount), nil
}

func buildRunResult(receipts types.Receipts, durations []slotDurations, txCount int) RunResult {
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
	}
	return RunResult{
		Receipts:                   receipts,
		FirstExecutionTimes:        firstExecutionTimes,
		FirstExecFinish:            firstExecFinish,
		ReexecutionTimes:           reexecutionTimes,
		ReexecCounts:               reexecCounts,
		ReadSetValidationTimes:     readSetValidationTimes,
		WriteSetCommitTimes:        writeSetCommitTimes,
		FirstExecutionGasRatios:    firstExecutionGasRatios,
		ReadSetValidationGasRatios: readSetValidationGasRatios,
		ReexecutionGasRatios:       reexecutionGasRatios,
		WriteSetCommitGasRatios:    writeSetCommitGasRatios,
	}
}

// advanceToScheduledStart implements Rule 1.
func (e *PrebuiltScheduleExecutor) advanceToScheduledStart(workerID int, placement *TaskPlacement) error {
	current, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return err
	}
	switch {
	case placement.Gas == current:
		return nil
	case placement.Gas > current:
		return e.core.AddTopLevelGas(workerID, placement.Gas-current)
	default:
		return &ScheduleInvalidError{
			Stage:        "runtime",
			Reason:       fmt.Sprintf("worker %d at gas %d cannot run task scheduled to start at lower gas %d", workerID, current, placement.Gas),
			Task:         placementCopy(placement),
			ActualGas:    current,
			RequestedGas: placement.Gas,
		}
	}
}

// waitUntilLeastGasWorker implements Rule 2.
func (e *PrebuiltScheduleExecutor) waitUntilLeastGasWorker(
	ctx context.Context,
	workerID int,
	placement *TaskPlacement,
	stop *atomic.Bool,
	workerDone []atomic.Bool,
) error {
	selfGas := placement.Gas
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
func (e *PrebuiltScheduleExecutor) waitForValidationPredecessors(
	ctx context.Context,
	workerID int,
	placement *TaskPlacement,
	stop *atomic.Bool,
) error {
	myPos := workerPositionForGas(placement.Gas, placement.WorkerID)
	txIndex := placement.TxIndex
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
				if !(pos < myPos) {
					return &ScheduleInvalidError{
						Stage:     "runtime",
						Reason:    fmt.Sprintf("Execute(tx=%d) finished at position %d, not strictly before Validate(tx=%d) at position %d", txIndex, pos, txIndex, myPos),
						Task:      placementCopy(placement),
						ActualPos: pos,
					}
				}
				execChecked = true
			}
		}
		if !priorValidateChecked {
			done, pos := e.commitCompletionIfDone(txIndex - 1)
			if done {
				if !(pos < myPos) {
					return &ScheduleInvalidError{
						Stage:     "runtime",
						Reason:    fmt.Sprintf("Validate(tx=%d) finished commit at position %d, not strictly before Validate(tx=%d) at position %d", txIndex-1, pos, txIndex, myPos),
						Task:      placementCopy(placement),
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
	executionDuration := time.Since(start)
	durations[txIndex].firstExecution = executionDuration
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
	if !valid {
		reexecutionStartGas := workerGas
		start := time.Now()
		reexecData, err := e.core.executeTx(ctx, workerID, txIndex, validateVersion)
		if err != nil {
			return &TxIndexedError{Index: txIndex, Err: err}
		}
		reexecutionDuration := time.Since(start)
		old := e.txExecData[txIndex].data.Swap(reexecData)
		e.core.releaseExecutionData(old)
		data = reexecData
		durations[txIndex].reExecution = reexecutionDuration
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
	result, err := e.core.commitTx(txIndex, data, commitVersion, workerID)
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
