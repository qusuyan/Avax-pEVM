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

// ExecutorTypeInformed selects the informed executor: BlockSTM's block state
// and publish-at-execution model, scheduled from a DependencyDAG supplied
// with the block instead of discovered through validation
// (doc/done/informed_executor_todo.md).
const ExecutorTypeInformed = "informed"

// currentDependencyDAG is the package-level handoff that feeds a block's
// dependency DAG into the informed executor factory, mirroring the schedule
// handoff of the prebuilt-schedule executor (currentSchedule). Callers Store
// before invoking the factory; the factory Swap-loads it back to nil so
// concurrent runs cannot share the same value.
var currentDependencyDAG atomic.Pointer[DependencyDAG]

// SetCurrentDependencyDAG installs the DAG that the next informed executor
// factory call will consume. Returns the previously installed DAG (if any)
// so test harnesses can save/restore.
func SetCurrentDependencyDAG(d *DependencyDAG) *DependencyDAG {
	return currentDependencyDAG.Swap(d)
}

// takeCurrentDependencyDAG pops the DAG, returning an error if none is set.
func takeCurrentDependencyDAG() (*DependencyDAG, error) {
	d := currentDependencyDAG.Swap(nil)
	if d == nil {
		return nil, &DependencyDAGError{Stage: "parse", Err: fmt.Errorf("no dependency DAG installed via SetCurrentDependencyDAG")}
	}
	return d, nil
}

// InformedExecutor runs a block whose read-after-write dependency DAG is
// known up front. Each transaction executes exactly once, after every
// predecessor in the DAG has published its writes, against the
// txIndex-keyed MVCC block state shared with the BlockSTM executor. With an
// exact DAG every read resolves to the version sequential execution would
// produce, so there is no validation, no re-execution and no estimate
// marker; the DAG is trusted (research setting, doc §0 item 3), and an
// inexact one shows up as a state or receipt root mismatch at insertion,
// not at run time. Finalization folds the MVCC histories at WriteBack and
// builds receipts in transaction order, as BlockSTM does.
//
// A DAG is exact only for the TxnState it was recorded with, and the repack
// builder records with DeltaTxnState: there a balance credit is a delta
// write and no read, while BaseTxnState turns the same credit into a
// recorded read plus an absolute write, a read-modify-write the Delta DAG
// leaves unordered (every coinbase fee credit, every transfer recipient).
// Without validation that is a lost update, so the executor assumes the
// Delta TxnState factory; it is not checked.
type InformedExecutor struct {
	cfg       Config
	core      *executorCore
	mvmem     *parallel.StateDBBlockSTMBlockState
	scheduler *informedScheduler
	workers   int
	finalData []atomic.Pointer[txExecutionData]

	// tracer collects per-task time traces when
	// CORETH_PARALLEL_TASK_TRACE_FILE is set; nil otherwise (see
	// task_trace.go). Like BlockSTM there is no per-worker gas clock, so
	// ClaimGas/EndGas are zero in its rows.
	tracer *taskTracer
}

func newInformedExecutor(cfg Config, runtimeCfg *Runtime, dag *DependencyDAG) (*InformedExecutor, error) {
	mvmem, ok := runtimeCfg.BlockState.(*parallel.StateDBBlockSTMBlockState)
	if !ok {
		return nil, fmt.Errorf("informed executor requires *parallel.StateDBBlockSTMBlockState block state, got %T", runtimeCfg.BlockState)
	}
	if runtimeCfg.TxnStateFactory == nil {
		return nil, fmt.Errorf("informed executor requires a non-nil TxnState factory")
	}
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
	scheduler, err := newInformedScheduler(dag, core.txCount())
	if err != nil {
		return nil, err
	}
	return &InformedExecutor{
		cfg:       cfg,
		core:      core,
		mvmem:     mvmem,
		scheduler: scheduler,
		workers:   workers,
		finalData: make([]atomic.Pointer[txExecutionData], core.txCount()),
	}, nil
}

// Stalls returns how many times a worker found no transaction ready while the
// block was unfinished (informedScheduler.stalls). Observational.
func (e *InformedExecutor) Stalls() int64 {
	return e.scheduler.stalls.Load()
}

func (e *InformedExecutor) Run(ctx context.Context) (RunResult, error) {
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
		totalWaitNanos   atomic.Int64
	)
	storeErr := func(err error) {
		if err == nil {
			return
		}
		errCopy := err
		runErr.CompareAndSwap(nil, &errCopy)
		stop.Store(true)
		e.scheduler.stop()
	}

	worker := func(workerID int) {
		workerStart := time.Now()
		defer func() {
			if r := recover(); r != nil {
				storeErr(fmt.Errorf("informed: worker %d panicked: %v", workerID, r))
			}
			totalWorkerNanos.Add(int64(time.Since(workerStart)))
			wg.Done()
		}()
		workerCtx := WithWorkerID(ctx, workerID)
		for {
			if stop.Load() {
				return
			}
			if err := ctx.Err(); err != nil {
				storeErr(err)
				return
			}
			waitStart := time.Now()
			txIndex, ok := e.scheduler.next(ctx)
			waitNs := int64(time.Since(waitStart))
			totalWaitNanos.Add(waitNs)
			if !ok {
				// next also gives up on a cancelled context; report that as
				// the block's error rather than an unfinished schedule.
				storeErr(ctx.Err())
				return
			}
			if err := e.runExecuteTask(workerCtx, workerID, txIndex, durations, blockStart, waitNs); err != nil {
				storeErr(&TxIndexedError{Index: txIndex, Err: err})
				return
			}
			// Release dependents only after the writes are published
			// (runExecuteTask records them before returning), so a
			// successor never starts before its predecessor's versions are
			// visible.
			e.scheduler.finish(txIndex)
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
	if !e.scheduler.done() {
		return RunResult{}, fmt.Errorf("informed: workers exited with %d of %d transactions executed", e.scheduler.executed.Load(), txCount)
	}
	if e.mvmem.HasEstimates() {
		// Never expected: nothing converts writes to estimates here.
		return RunResult{}, fmt.Errorf("informed: estimates remain after scheduler completion")
	}

	receipts := make(types.Receipts, txCount)
	cumulativeGas := uint64(0)
	firstExecutionTimes := make([]time.Duration, txCount)
	firstExecFinish := time.Duration(0)
	lastExecTimes := make([]time.Duration, txCount)
	for i := 0; i < txCount; i++ {
		data := e.finalData[i].Load()
		if data == nil {
			return RunResult{}, fmt.Errorf("informed: tx %d has no committed execution data", i)
		}
		if data.exec == nil {
			return RunResult{}, fmt.Errorf("informed: tx %d has no execution result", i)
		}
		// A consensus-level ApplyMessage error must fail the block, matching
		// executorCore.commitTx and the BlockSTM finalization.
		if data.exec.Err != nil {
			return RunResult{}, &TxIndexedError{Index: i, Err: fmt.Errorf("informed: execution failed: %w", data.exec.Err)}
		}
		cumulativeGas += data.exec.GasUsed
		// No per-tx commit path consumes the shared gas admission, so the
		// block gas limit is enforced here at finalization, as in BlockSTM.
		if cumulativeGas > e.core.runtime.BlockGasLimit {
			return RunResult{}, &TxIndexedError{Index: i, Err: fmt.Errorf("informed: cumulative gas %d exceeds block gas limit %d", cumulativeGas, e.core.runtime.BlockGasLimit)}
		}
		receipts[i] = e.core.runtime.BuildReceipt(i, data.txState, data.exec, cumulativeGas)
		firstExecutionTimes[i] = durations[i].firstExecution
		if durations[i].firstExecutionFinish > firstExecFinish {
			firstExecFinish = durations[i].firstExecutionFinish
		}
		lastExecTimes[i] = durations[i].lastExecutionDuration
	}

	if err := e.core.writeBack(); err != nil {
		return RunResult{}, err
	}

	return RunResult{
		Receipts:            receipts,
		FirstExecutionTimes: firstExecutionTimes,
		FirstExecFinish:     firstExecFinish,
		ReexecutionTimes:    make([]time.Duration, txCount),
		ReexecCounts:        make([]int64, txCount),
		LastExecutionTimes:  lastExecTimes,
		TotalWorkerRunTime:  time.Duration(totalWorkerNanos.Load()),
		TotalSpinWaitTime:   time.Duration(totalWaitNanos.Load()),
		TaskTraces:          e.tracer.merge(),
	}, nil
}

// runExecuteTask executes txIndex once and publishes its logs, preimages and
// read/write sets to the block state. The scheduler guarantees every
// predecessor has already published, so the execution is final.
func (e *InformedExecutor) runExecuteTask(ctx context.Context, workerID int, txIndex int, durations []slotDurations, blockStart time.Time, waitNs int64) error {
	traceStartNs := int64(0)
	if e.tracer != nil {
		traceStartNs = e.tracer.rel()
	}
	start := time.Now()
	snapshot := parallel.BlockSTMSnapshotVersion(txIndex)
	data, err := e.core.executeTx(ctx, workerID, txIndex, snapshot)
	if err != nil {
		return err
	}
	executionDuration := time.Since(start)

	bts, ok := data.txState.(blockSTMTxAccessor)
	if !ok {
		return fmt.Errorf("informed: tx %d returned %T; expected a TxnState exposing ReadSet/WriteSet/Preimages", txIndex, data.txState)
	}
	if blockingTx, blocked := bts.TakePendingDep(); blocked {
		// Unreachable unless an estimate was written, which nothing here does.
		e.core.releaseExecutionData(data)
		return fmt.Errorf("informed: tx %d read an estimate written by tx %d", txIndex, blockingTx)
	}

	// Stage logs/preimages first so a Record success is never observed
	// without its side-effects also being staged.
	logs := bts.GetLogs(bts.TxHash(), 0, common.Hash{})
	if err := e.mvmem.AddLogs(txIndex, workerID, logs); err != nil {
		return err
	}
	if err := e.mvmem.AddPreimages(txIndex, workerID, bts.Preimages()); err != nil {
		return err
	}
	e.mvmem.Record(txIndex, 0, bts.ReadSet(), bts.WriteSet())
	e.finalData[txIndex].Store(data)

	durations[txIndex].firstExecution = executionDuration
	durations[txIndex].firstExecutionFinish = time.Since(blockStart)
	durations[txIndex].lastExecutionDuration = executionDuration

	if e.tracer != nil {
		gasUsed := uint64(0)
		if data.exec != nil {
			gasUsed = data.exec.GasUsed
		}
		e.tracer.add(workerID, TaskTrace{
			Kind:        TaskTraceKindExecute,
			TxIndex:     txIndex,
			Incarnation: 0,
			GasUsed:     gasUsed,
			StartNs:     traceStartNs,
			EndNs:       e.tracer.rel(),
			WaitNs:      waitNs,
			Flag:        TaskTraceFlagOK,
		})
	}
	return nil
}

var _ Executor = (*InformedExecutor)(nil)
