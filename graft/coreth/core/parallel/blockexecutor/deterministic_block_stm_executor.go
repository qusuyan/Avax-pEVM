package blockexecutor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
	ethcore "github.com/ava-labs/libevm/core"
	"github.com/ava-labs/libevm/core/types"
	ethparams "github.com/ava-labs/libevm/params"
)

// Experiment knobs (benchmarking only — default env-unset values reproduce
// the shipped behavior exactly).
//
// DET_BSTM_VAL_GAS_PER_READ (uint, default 0): charge this much gas per
// recorded read to the validating worker's clock BEFORE the validation runs.
// A non-zero charge un-pins the least-gas gate for the validation's wall
// duration, so other workers claim (and other validations run) concurrently.
// The validation still checks reads at the STRICT claim cutoff; only failure
// publications (estimates, ReadyA slot, abort rewinds) are stamped at the
// post-charge clock, preserving the publish-while-clock==stamp availability
// invariant. Trade-off: duplicate re-validations of an in-flight incarnation
// become interleaving-dependent, so the exact SCHEDULE is no longer
// reproducible run-to-run in this mode (tryAbort's incarnation check keeps
// results exact). 100 = EIP-2929 warm-SLOAD cost, the natural starting point.
//
// DET_BSTM_SPIN_MODE (default "gosched"): what a worker does between failed
// gate checks. "gosched" = runtime.Gosched() every iteration (shipped
// behavior); "spin" = pure busy loop, never yields (only sensible while
// workers < GOMAXPROCS — relies on Go's async preemption otherwise);
// "hybrid" = yield every 64th pause.
const (
	detSpinGosched = iota
	detSpinPure
	detSpinHybrid
)

func detExperimentKnobs() (valGasPerRead uint64, spinMode int) {
	if v := os.Getenv("DET_BSTM_VAL_GAS_PER_READ"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 32); err == nil {
			valGasPerRead = n
		}
	}
	switch os.Getenv("DET_BSTM_SPIN_MODE") {
	case "spin":
		spinMode = detSpinPure
	case "hybrid":
		spinMode = detSpinHybrid
	}
	return valGasPerRead, spinMode
}

// DeterministicBlockSTMExecutor implements the deterministic BlockSTM design
// (doc/done/deterministic_block_stm_design.md): BlockSTM's optimistic
// publish-at-execution model with a fully deterministic schedule. The three
// changes relative to BlockSTMExecutor are the least-gas claim gate for
// every task, per-worker gas admission with monotone budgets (credited only
// by the self-issued stipend and fast-forward refunds), and
// gas-cutoff/txIndex-filtered reads over an append-only store that keeps
// all incarnations.
type DeterministicBlockSTMExecutor struct {
	cfg       Config
	core      *executorCore
	mvmem     *parallel.StateDBDeterministicBlockSTMBlockState
	scheduler *detBlockSTMScheduler
	workers   int

	finalData []atomic.Pointer[txExecutionData]

	// Experiment knobs — see detExperimentKnobs. Zero values reproduce the
	// shipped behavior exactly.
	valGasPerRead uint64
	spinMode      int

	// tracer collects per-task gas/time traces when
	// CORETH_PARALLEL_TASK_TRACE_FILE is set; nil otherwise (see
	// task_trace.go). Purely observational: it never feeds back into
	// scheduling decisions.
	tracer *taskTracer

	// Test-only observation hook (nil in production): called after each
	// fast-forward jump with the worker and its old/new clock.
	onFastForward func(workerID int, from, to uint64)
}

// spinPause is one failed-gate (or empty-claim) wait iteration under the
// configured spin mode.
func (e *DeterministicBlockSTMExecutor) spinPause(spins *int) {
	switch e.spinMode {
	case detSpinPure:
	case detSpinHybrid:
		*spins++
		if *spins%64 == 0 {
			runtime.Gosched()
		}
	default:
		runtime.Gosched()
	}
}

func newDeterministicBlockSTMExecutor(cfg Config, runtimeCfg *Runtime) (*DeterministicBlockSTMExecutor, error) {
	mvmem, ok := runtimeCfg.BlockState.(*parallel.StateDBDeterministicBlockSTMBlockState)
	if !ok {
		return nil, fmt.Errorf("deterministic-block-stm executor requires *parallel.StateDBDeterministicBlockSTMBlockState block state, got %T", runtimeCfg.BlockState)
	}
	if runtimeCfg.TxnStateFactory == nil {
		return nil, fmt.Errorf("deterministic-block-stm executor requires a non-nil TxnState factory")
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
	txCount := core.txCount()
	valGasPerRead, spinMode := detExperimentKnobs()
	return &DeterministicBlockSTMExecutor{
		cfg:           cfg,
		core:          core,
		mvmem:         mvmem,
		scheduler:     newDetBlockSTMScheduler(txCount),
		workers:       workers,
		finalData:     make([]atomic.Pointer[txExecutionData], txCount),
		valGasPerRead: valGasPerRead,
		spinMode:      spinMode,
	}, nil
}

// detTaskKind is the action acquireNextTask hands back to the worker loop.
type detTaskKind uint8

const (
	detTaskStop detTaskKind = iota
	detTaskExecute
	detTaskValidate
)

type detTask struct {
	kind        detTaskKind
	txIndex     int
	incarnation uint32
	// claimGas is the worker's clock at claim time. Both execution snapshots
	// and validation cutoffs use it directly, with strict (< claimGas)
	// visibility.
	claimGas uint64
}

func (e *DeterministicBlockSTMExecutor) Run(ctx context.Context) (RunResult, error) {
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
		done             atomic.Bool
		wg               sync.WaitGroup
		totalWorkerNanos atomic.Int64
		totalSpinNanos   atomic.Int64
	)
	workerIdle := make([]atomic.Bool, workers)
	workerDone := make([]atomic.Bool, workers)
	for i := range workerIdle {
		workerIdle[i].Store(true)
	}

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
			if r := recover(); r != nil {
				storeErr(fmt.Errorf("deterministic-block-stm: worker %d panicked: %v", workerID, r))
			}
			// Idle before done so peers' gate and quiescence checks never see
			// a departed worker as busy.
			workerIdle[workerID].Store(true)
			workerDone[workerID].Store(true)
			totalWorkerNanos.Add(int64(time.Since(workerStart)))
			totalSpinNanos.Add(spinNanos)
		}()
		workerCtx := WithWorkerID(ctx, workerID)
		for {
			// acquireNextTask spins on the least-gas gate; its whole duration
			// is scheduler wait, not tx work.
			spinStart := time.Now()
			task, err := e.acquireNextTask(ctx, workerID, &stop, &done, workerIdle, workerDone)
			waitNs := int64(time.Since(spinStart))
			spinNanos += waitNs
			if err != nil {
				storeErr(err)
				return
			}
			switch task.kind {
			case detTaskStop:
				return
			case detTaskExecute:
				if err := e.runExecuteTask(workerCtx, workerID, task, durations, blockStart, waitNs); err != nil {
					storeErr(err)
					return
				}
			case detTaskValidate:
				if err := e.runValidateTask(workerID, task, durations, waitNs); err != nil {
					storeErr(err)
					return
				}
			}
			// Retirement: the idle flag is the strictly-last store of every
			// task (after all publications and clock bumps), which is what
			// makes the quiescence-based fast-forward and done reads sound.
			workerIdle[workerID].Store(true)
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
	if !done.Load() {
		return RunResult{}, fmt.Errorf("deterministic-block-stm: workers exited before completion")
	}
	if e.mvmem.HasDanglingEstimates() {
		return RunResult{}, fmt.Errorf("deterministic-block-stm: estimates remain after scheduler completion")
	}

	receipts := make(types.Receipts, txCount)
	cumulativeGas := uint64(0)
	firstExecutionTimes := make([]time.Duration, txCount)
	firstExecFinish := time.Duration(0)
	reexecutionTimes := make([]time.Duration, txCount)
	reexecCounts := make([]int64, txCount)
	lastExecTimes := make([]time.Duration, txCount)
	readSetValidationTimes := make([]time.Duration, txCount)
	for i := 0; i < txCount; i++ {
		data := e.finalData[i].Load()
		if data == nil {
			return RunResult{}, fmt.Errorf("deterministic-block-stm: tx %d has no committed execution data", i)
		}
		if data.exec == nil {
			return RunResult{}, fmt.Errorf("deterministic-block-stm: tx %d has no execution result", i)
		}
		// A FINAL failed application (stale-free, validated) means the tx
		// fails against its true predecessor state: the block is invalid,
		// exactly as on the sequential path. (Failed==true with Err==nil is
		// a normal failed-receipt result and flows through.) Speculative
		// errors mid-run were retryable; this is the deterministic first
		// error in tx order.
		if data.exec.Err != nil {
			return RunResult{}, &TxIndexedError{Index: i, Err: data.exec.Err}
		}
		cumulativeGas += data.exec.GasUsed
		// Per-tx admission ran against per-worker budgets; the block-level
		// cap is enforced here cumulatively in tx order, as in BlockSTM.
		if cumulativeGas > e.core.runtime.BlockGasLimit {
			return RunResult{}, &TxIndexedError{Index: i, Err: fmt.Errorf("deterministic-block-stm: cumulative gas %d exceeds block gas limit %d", cumulativeGas, e.core.runtime.BlockGasLimit)}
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
		TotalWorkerRunTime:     time.Duration(totalWorkerNanos.Load()),
		TotalSpinWaitTime:      time.Duration(totalSpinNanos.Load()),
		TaskTraces:             e.tracer.merge(),
	}, nil
}

// acquireNextTask spins until the worker is the least-gas worker, then makes
// one claim decision. It also owns the fast-forward and done logic — the one
// place that deliberately reads task-side state at stamps at or above the
// claimer's position, sound only under the idle-flag-last store order plus
// the fact that idle workers cannot start work while this worker is least.
func (e *DeterministicBlockSTMExecutor) acquireNextTask(
	ctx context.Context,
	workerID int,
	stop *atomic.Bool,
	done *atomic.Bool,
	workerIdle []atomic.Bool,
	workerDone []atomic.Bool,
) (detTask, error) {
	// Freeze-then-reconfirm state for the branches that read task-side state
	// at stamps at or above p (fast-forward, done, stuck detection). A single
	// observation races task retirement: a worker can publish its rewinds and
	// go idle between this worker's claim and the idle check. Once the freeze
	// condition is observed, however, no other worker can produce anything
	// new below the relevant bound (idle workers are frozen while this worker
	// is least; busy workers only publish above their live clocks), so acting
	// is sound exactly when a RE-claim under the observed freeze reproduces
	// the same view. armedFF/armedQuiescent carry the previous iteration's
	// confirmed observation; any other outcome disarms them.
	const unarmed = ^uint64(0)
	armedFF := unarmed
	armedQuiescent := false
	spins := 0

	for {
		if stop.Load() || done.Load() {
			return detTask{kind: detTaskStop}, nil
		}
		if err := ctx.Err(); err != nil {
			return detTask{}, err
		}
		p, err := e.core.workerGasConsumed(workerID)
		if err != nil {
			return detTask{}, err
		}
		least, err := e.isLeastGasWorker(workerID, p, workerDone)
		if err != nil {
			return detTask{}, err
		}
		if !least {
			armedFF, armedQuiescent = unarmed, false
			e.spinPause(&spins)
			continue
		}
		// No barrier beyond the gate is needed: every cutoff in the system is
		// STRICT at the claim position (execution snapshots, validation
		// cutoffs, rewind absorption, read-set selection all consume stamps
		// < p). A fact stamped g is published while its producer's clock is
		// exactly g; a claim at p > g requires that producer's clock to have
		// passed p (the gate), which happens only after its end-of-task bump,
		// i.e. after the publication completed. Facts stamped exactly p are
		// simply invisible at p and are consumed by later claims.
		claim := e.scheduler.claim(p, func(txIndex int) bool {
			remaining, err := e.core.remainingGas(workerID)
			if err != nil {
				// perWorkerGasAdmission errors exactly when the worker's net
				// consumption plus its deferred gas exceeds its budget: treat
				// as unaffordable so exhaustion surfaces as the indexed
				// admission failure, not an anonymous hard error.
				return false
			}
			// Headroom for the execution pre-charge: executeTx advances the
			// clock by up to TxGas before sampling the gas pool, so a claim
			// admitted on tx.Gas() alone could systematically starve the
			// pool one step later (review round 2).
			return e.core.txs[txIndex].Gas()+ethparams.TxGas <= remaining
		})

		switch claim.kind {
		case detClaimValidate:
			workerIdle[workerID].Store(false)
			// No claim-time bump: the validation runs at STRICT cutoff p, so
			// it consumes exactly the facts any claim at p is entitled to.
			// Estimate stamps on failure land at p — strictly above the
			// validated publication (claim eligibility puts it below p) and
			// visible to any later claim above p.
			return detTask{kind: detTaskValidate, txIndex: claim.txIndex, incarnation: claim.incarnation, claimGas: p}, nil
		case detClaimExecute:
			workerIdle[workerID].Store(false)
			return detTask{kind: detTaskExecute, txIndex: claim.txIndex, incarnation: claim.incarnation, claimGas: p}, nil
		case detClaimAdmissionFail:
			// Per-worker budget exhaustion: the worker does not proceed and
			// the block is invalid (design doc, Gas Admission case 2).
			return detTask{}, &TxIndexedError{Index: claim.txIndex, Err: fmt.Errorf("gas limit reached")}
		case detClaimNone:
			if claim.hasPending {
				// Work exists only at stamps at or above p. Jump once no
				// other worker can ever publish below the target: busy
				// workers must have passed it (their future stamps exceed
				// their live clocks); idle workers publish nothing and are
				// frozen while this worker is least. The jump fires only
				// when a re-claim under the held condition reproduces the
				// same minimum — otherwise a late-retiring worker's lower
				// rewind could make the jump target wall-dependent.
				armedQuiescent = false
				gMin := claim.minPendingStamp
				ok, err := e.othersPastOrIdle(workerID, gMin, workerIdle, workerDone)
				if err != nil {
					return detTask{}, err
				}
				if !ok {
					armedFF = unarmed
					e.spinPause(&spins)
					continue
				}
				if armedFF != gMin {
					armedFF = gMin
					continue
				}
				delta := gMin + 1 - p
				if err := e.core.AddTopLevelGas(workerID, delta); err != nil {
					return detTask{}, err
				}
				// Budget-neutral: the jump is scheduler time, not consensus
				// gas.
				if err := e.core.gasAdmission.RefundGas(workerID, delta); err != nil {
					return detTask{}, err
				}
				if e.onFastForward != nil {
					e.onFastForward(workerID, p, gMin+1)
				}
				if e.tracer != nil {
					now := e.tracer.rel()
					e.tracer.add(workerID, TaskTrace{
						Kind:     TaskTraceKindFastForward,
						TxIndex:  -1,
						ClaimGas: p,
						EndGas:   gMin + 1,
						StartNs:  now,
						EndNs:    now,
						Flag:     TaskTraceFlagFF,
					})
				}
				armedFF = unarmed
				continue
			}
			// Nothing pending at any stamp. Establish quiescence (every
			// other worker idle), then let ONE more claim run under the
			// freeze: only if it still reports nothing is the view complete.
			armedFF = unarmed
			allIdle, err := e.othersPastOrIdle(workerID, ^uint64(0), workerIdle, workerDone)
			if err != nil {
				return detTask{}, err
			}
			if !allIdle {
				armedQuiescent = false
				e.spinPause(&spins)
				continue
			}
			if !armedQuiescent {
				armedQuiescent = true
				continue
			}
			if claim.drained {
				done.Store(true)
				return detTask{kind: detTaskStop}, nil
			}
			// Confirmed quiescent and not drained: nothing can ever appear
			// again — loud-fail instead of spinning forever.
			return detTask{}, fmt.Errorf("deterministic-block-stm: scheduler stuck with no pending work and no active tasks: %s", e.scheduler.debugState(p))
		default:
			return detTask{}, fmt.Errorf("deterministic-block-stm: unknown claim kind %d", claim.kind)
		}
	}
}

// isLeastGasWorker mirrors DeterministicExecutor.isLeastGasWorker: ties break
// toward the lower worker ID, exited workers are excluded.
func (e *DeterministicBlockSTMExecutor) isLeastGasWorker(workerID int, selfGas uint64, workerDone []atomic.Bool) (bool, error) {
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

// othersPastOrIdle reports whether every other non-exited worker either has
// a clock strictly above gMin or is idle. The clock is read before the idle
// flag; a worker observed idle has completed all its publications (the
// idle-flag-last store order).
func (e *DeterministicBlockSTMExecutor) othersPastOrIdle(workerID int, gMin uint64, workerIdle []atomic.Bool, workerDone []atomic.Bool) (bool, error) {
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
		if otherGas > gMin {
			continue
		}
		if !workerIdle[otherID].Load() {
			return false, nil
		}
	}
	return true, nil
}

// runExecuteTask runs one execution attempt claimed at task.claimGas. On an
// estimate dependency the attempt is dropped and its TxnState returned to
// the pool (the pool-starvation backstop below is the only other release
// path, and it hard-errors the run; Recorded states are immortal); on
// success it publishes through Record + finishExecutionPublish in the
// mandated store order.
func (e *DeterministicBlockSTMExecutor) runExecuteTask(ctx context.Context, workerID int, task detTask, durations []slotDurations, blockStart time.Time, waitNs int64) error {
	p := task.claimGas
	startVersion := parallel.DetBlockSTMSnapshotVersion(p, task.txIndex)
	traceStartNs := int64(0)
	if e.tracer != nil {
		traceStartNs = e.tracer.rel()
	}
	start := time.Now()
	data, err := e.core.executeTx(ctx, workerID, task.txIndex, startVersion)
	if err != nil {
		return &TxIndexedError{Index: task.txIndex, Err: err}
	}
	executionDuration := time.Since(start)

	// Stipend inflation is refunded per attempt so the per-worker budget
	// tracks consensus gas continuously; the clock keeps it (schedule time).
	stipendGas := data.stipendCount * ethparams.CallStipend
	if stipendGas > 0 {
		if err := e.core.gasAdmission.RefundGas(workerID, stipendGas); err != nil {
			return &TxIndexedError{Index: task.txIndex, Err: err}
		}
	}
	endGas, err := e.core.workerGasConsumed(workerID)
	if err != nil {
		return &TxIndexedError{Index: task.txIndex, Err: err}
	}

	bts, ok := data.txState.(blockSTMTxAccessor)
	if !ok {
		return &TxIndexedError{Index: task.txIndex, Err: fmt.Errorf("txn state %T does not expose ReadSet/WriteSet/Preimages", data.txState)}
	}

	if data.exec != nil && isPoolStarvation(data.exec.Err) {
		// Rev-5 backstop: a pool-starved attempt (the gas pool is built from
		// the per-worker remaining budget) is worker-budget exhaustion, not
		// a transaction result. It must never be Recorded — a starved empty
		// publication would validate cleanly and silently corrupt the block.
		e.core.releaseExecutionData(data)
		return &TxIndexedError{Index: task.txIndex, Err: fmt.Errorf("gas limit reached")}
	}

	if blocker, blocked := bts.TakePendingDep(); blocked {
		// The attempt read an estimate: drop it (never Recorded, so the
		// TxnState is safely recyclable) and hand the dependency to the
		// scheduler, which produces the deterministic wake stamp.
		if e.tracer != nil {
			gasUsed := uint64(0)
			if data.exec != nil {
				gasUsed = data.exec.GasUsed
			}
			rAccts, rObjs, rCode := summarizeReadSet(bts.ReadSet())
			wAccts, wObjs := summarizeWriteSet(bts.WriteSet())
			e.tracer.add(workerID, TaskTrace{
				Kind:        TaskTraceKindExecute,
				TxIndex:     task.txIndex,
				Incarnation: task.incarnation,
				ClaimGas:    p,
				EndGas:      endGas,
				GasUsed:     gasUsed,
				StartNs:     traceStartNs,
				EndNs:       e.tracer.rel(),
				WaitNs:      waitNs,
				Flag:        TaskTraceFlagBlocked,
				DataLen:     len(e.core.txs[task.txIndex].Data()),
				ReadAccts:   rAccts,
				ReadObjs:    rObjs,
				CodeAccts:   rCode,
				WriteAccts:  wAccts,
				WriteObjs:   wObjs,
			})
		}
		e.core.releaseExecutionData(data)
		// The dropped attempt's clock burn stays charged against the worker
		// budget: budgets are monotone (deterministic-executor parity) and
		// speculative burn is absorbed by the per-worker BlockGasLimit
		// headroom, exactly as in the deterministic executor.
		e.scheduler.blockOnDependency(task.txIndex, blocker, p, endGas)
	} else {
		logs := bts.GetLogs(bts.TxHash(), 0, common.Hash{})
		if err := e.mvmem.AddLogs(task.txIndex, workerID, logs); err != nil {
			return &TxIndexedError{Index: task.txIndex, Err: err}
		}
		if err := e.mvmem.AddPreimages(task.txIndex, workerID, bts.Preimages()); err != nil {
			return &TxIndexedError{Index: task.txIndex, Err: err}
		}
		didNotWriteNewKeys := e.mvmem.Record(task.txIndex, task.incarnation, endGas, bts.ReadSet(), bts.WriteSet())

		// Superseded data is deliberately NOT released: the store's stamped
		// read-set list aliases it for the rest of the run.
		e.finalData[task.txIndex].Swap(data)
		e.scheduler.finishExecutionPublish(task.txIndex, task.incarnation, endGas, didNotWriteNewKeys)

		if task.incarnation == 0 {
			durations[task.txIndex].firstExecution = executionDuration
			durations[task.txIndex].firstExecutionFinish = time.Since(blockStart)
		} else {
			durations[task.txIndex].reExecution += executionDuration
			durations[task.txIndex].reExecCount++
		}
		durations[task.txIndex].lastExecutionDuration = executionDuration

		if e.tracer != nil {
			gasUsed := uint64(0)
			if data.exec != nil {
				gasUsed = data.exec.GasUsed
			}
			rAccts, rObjs, rCode := summarizeReadSet(bts.ReadSet())
			wAccts, wObjs := summarizeWriteSet(bts.WriteSet())
			e.tracer.add(workerID, TaskTrace{
				Kind:        TaskTraceKindExecute,
				TxIndex:     task.txIndex,
				Incarnation: task.incarnation,
				ClaimGas:    p,
				EndGas:      endGas,
				GasUsed:     gasUsed,
				StartNs:     traceStartNs,
				EndNs:       e.tracer.rel(),
				WaitNs:      waitNs,
				Flag:        TaskTraceFlagOK,
				DataLen:     len(e.core.txs[task.txIndex].Data()),
				ReadAccts:   rAccts,
				ReadObjs:    rObjs,
				CodeAccts:   rCode,
				WriteAccts:  wAccts,
				WriteObjs:   wObjs,
			})
		}
	}

	// End-of-task bump: the worker's own next claim (cutoff endGas+1) sees
	// everything this task published.
	return e.core.AddTopLevelGas(workerID, 1)
}

// runValidateTask validates (txIndex, incarnation) at STRICT cutoff
// claimGas: it consumes exactly the facts any claim at that position is
// entitled to, which is what makes the gate alone sufficient for
// availability. On failure it aborts atomically — estimates append inside
// the slot's critical section, stamped at the cutoff — and emits the
// failure rewinds. Every outcome ends with the uniform +1 bump so the
// worker's own next claim (position cutoff+1) sees this task's
// publications, and so the gate always makes progress.
func (e *DeterministicBlockSTMExecutor) runValidateTask(workerID int, task detTask, durations []slotDurations, waitNs int64) error {
	cutoff := task.claimGas
	traceStartNs := int64(0)
	var traceReads uint64
	if e.tracer != nil {
		traceStartNs = e.tracer.rel()
		// O(#accounts) count of the read set this validation walks; outside
		// the validation timer so the measured duration is unperturbed.
		traceReads = e.mvmem.RecordedReadCountAt(task.txIndex, cutoff)
	}
	// Experimental validation charging (DET_BSTM_VAL_GAS_PER_READ): bill the
	// clock per recorded read BEFORE validating, so the gate un-pins and
	// other workers claim concurrently while the walk runs. The validation
	// itself keeps the strict claim cutoff; failure publications move to the
	// post-charge clock stamp so facts still publish while the producer's
	// clock equals their stamp.
	stampGas := cutoff
	if e.valGasPerRead > 0 {
		if charge := e.valGasPerRead * e.mvmem.RecordedReadCountAt(task.txIndex, cutoff); charge > 0 {
			if err := e.core.AddTopLevelGas(workerID, charge); err != nil {
				return &TxIndexedError{Index: task.txIndex, Err: err}
			}
			endGas, err := e.core.workerGasConsumed(workerID)
			if err != nil {
				return &TxIndexedError{Index: task.txIndex, Err: err}
			}
			stampGas = endGas
		}
	}
	start := time.Now()
	valid := e.mvmem.ValidateReadSetAt(task.txIndex, cutoff, workerID)
	durations[task.txIndex].readSetValidation += time.Since(start)
	traceValidate := func(flag string) {
		if e.tracer == nil {
			return
		}
		e.tracer.add(workerID, TaskTrace{
			Kind:        TaskTraceKindValidate,
			TxIndex:     task.txIndex,
			Incarnation: task.incarnation,
			ClaimGas:    cutoff,
			EndGas:      stampGas,
			Reads:       traceReads,
			StartNs:     traceStartNs,
			EndNs:       e.tracer.rel(),
			WaitNs:      waitNs,
			Flag:        flag,
		})
	}
	if valid {
		traceValidate(TaskTraceFlagOK)
		return e.core.AddTopLevelGas(workerID, 1)
	}
	aborted := e.scheduler.tryAbort(task.txIndex, task.incarnation, stampGas, func() {
		e.mvmem.AppendEstimates(task.txIndex, task.incarnation, stampGas)
	})
	if aborted {
		e.scheduler.abortRewinds(task.txIndex, stampGas)
		traceValidate(TaskTraceFlagAbort)
	} else {
		traceValidate(TaskTraceFlagStale)
	}
	// The aborted attempt's burn stays charged to its executing worker:
	// budgets are monotone (deterministic-executor parity; only the
	// self-issued stipend and fast-forward refunds credit them).
	return e.core.AddTopLevelGas(workerID, 1)
}

// isPoolStarvation classifies an ExecutionResult error as gas-pool
// exhaustion. Two module-distinct sentinels exist with identical text:
// libevm's core.ErrGasLimitReached and coreth's own (graft/coreth/core),
// which this package cannot import without a cycle — the production
// ExecuteTx raises the coreth one, unwrapped, from GasPool.SubGas. Matching
// errors.Is on the libevm sentinel plus the sentinel's exact message covers
// both without touching the shared runtime wiring (whose error identity the
// sequential path's error-string parity depends on).
func isPoolStarvation(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ethcore.ErrGasLimitReached) {
		return true
	}
	msg := ethcore.ErrGasLimitReached.Error()
	return err.Error() == msg || strings.Contains(err.Error(), msg+":") || strings.HasSuffix(err.Error(), ": "+msg)
}

var _ Executor = (*DeterministicBlockSTMExecutor)(nil)
