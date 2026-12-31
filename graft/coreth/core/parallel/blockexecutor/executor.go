package blockexecutor

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/core/types"
)

const (
	ExecutorTypeSequential             = "sequential"
	ExecutorTypeSequentialValidate     = "sequential-validate"
	ExecutorTypeSequentialValidateMVCC = "sequential-validate-mvcc"
	ExecutorTypeDeterministic          = "deterministic"
	ExecutorTypeDeterministicSharedGas = "deterministic-shared-gas"
	ExecutorTypeDeterministicPrebuilt  = "deterministic-prebuilt"
	ExecutorTypeBlockSTM               = "block-stm"
)

type Factory func(cfg Config, b Builder) (Executor, error)

type RunResult struct {
	// Receipts is indexed by transaction. The deterministic-prebuilt
	// executor's skip mode leaves nil the receipt of a skipped transaction.
	Receipts            types.Receipts
	FirstExecutionTimes []time.Duration
	FirstExecFinish     time.Duration
	ReexecutionTimes    []time.Duration
	ReexecCounts        []int64
	// LastExecutionTimes records, per transaction, the execution DURATION of
	// that tx's FINAL (committed) execution. For a re-executed tx this is the
	// latency of its last re-execution.
	LastExecutionTimes         []time.Duration
	ReadSetValidationTimes     []time.Duration
	WriteSetCommitTimes        []time.Duration
	FirstExecutionGasRatios    []float64
	ReadSetValidationGasRatios []float64
	ReexecutionGasRatios       []float64
	WriteSetCommitGasRatios    []float64
	// TotalWorkerRunTime is the summed wall-clock lifetime of all worker
	// goroutines for this block (sum over workers of goroutine exit - entry).
	// Populated by every multi-worker executor; zero for the single-goroutine
	// sequential executor.
	TotalWorkerRunTime time.Duration
	// TotalSpinWaitTime is the summed time workers spent in scheduler wait
	// loops (the runtime.Gosched() busy-wait that blocks a worker until it is
	// eligible to take the next task). Only populated by the deterministic,
	// deterministic-prebuilt and informed executors (for informed it is a
	// blocking wait on the ready channel, not a spin); zero elsewhere. By construction
	// TotalSpinWaitTime <= TotalWorkerRunTime, so TotalWorkerRunTime -
	// TotalSpinWaitTime is the time workers spent doing useful work.
	TotalSpinWaitTime time.Duration
	// TaskTraces holds one entry per task attempt when per-task tracing is
	// enabled via CORETH_PARALLEL_TASK_TRACE_FILE (see task_trace.go); nil
	// otherwise. Currently populated by the block-stm, deterministic-block-stm,
	// and deterministic executors.
	TaskTraces []TaskTrace
}

type Executor interface {
	Run(ctx context.Context) (RunResult, error)
}

type TxResult struct {
	Receipt *types.Receipt
	Err     error
}

type ExecutionResult = parallel.ExecutionResult
type Runtime = parallel.Runtime
type Builder = parallel.RuntimeBuilder

type Config struct {
	Workers int

	// PrebuiltSkipInvalid and PrebuiltSkipFailed turn on the skip mode of the
	// deterministic-prebuilt executor (SKIP_INVALID and SKIP_FAILED in the
	// paper's Appendix C); every other executor ignores them. See
	// PrebuiltScheduleExecutor.
	PrebuiltSkipInvalid bool
	PrebuiltSkipFailed  bool
}

func NewSequentialExecutorFactory(_ Config, b Builder) (Executor, error) {
	r, err := b.NewLastWriterWinsRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	return newSequentialExecutor(r)
}

func NewSequentialValidateExecutorFactory(cfg Config, b Builder) (Executor, error) {
	r, err := b.NewLastWriterWinsRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	return newSequentialValidateExecutor(cfg, r)
}

func NewSequentialValidateMVCCExecutorFactory(cfg Config, b Builder) (Executor, error) {
	r, err := b.NewMVCCRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	return newSequentialValidateExecutor(cfg, r)
}

func NewDeterministicExecutorFactory(cfg Config, b Builder) (Executor, error) {
	r, err := b.NewMVCCRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	return newDeterministicExecutor(cfg, r, func(workers int) gasAdmission {
		return newPerWorkerGasAdmission(workers, r.BlockGasLimit)
	})
}

// NewDeterministicSharedGasExecutorFactory builds the deterministic executor
// with the shared (block-wide) gas admission used by the OCC and sequential
// executors. It is intended as a measurement counterpart to `deterministic`
// so the overhead of per-worker gas admission can be attributed independently
// from the scheduler/MVCC bookkeeping. See
// doc/done/deterministic_shared_gas_design.md.
//
// Measurement-mode budget: the shared admission is seeded with 2x the block
// gas limit. The deterministic scheduler may re-execute a transaction during
// validation, and each re-execution burns gas on the worker EVM that
// ultimately draws against the same shared pool. In the worst case every tx
// re-executes once, so doubling the pool ensures the admission never
// short-circuits a re-execution and we measure scheduler/MVCC overhead, not
// gas-limit artifacts. The per-worker variant doesn't need this because each
// worker has its own budget.
const deterministicSharedGasBudgetMultiplier = 2

func NewDeterministicSharedGasExecutorFactory(cfg Config, b Builder) (Executor, error) {
	r, err := b.NewMVCCRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	sharedBudget := r.BlockGasLimit * deterministicSharedGasBudgetMultiplier
	return newDeterministicExecutor(cfg, r, func(_ int) gasAdmission {
		return newSharedGasAdmission(sharedBudget)
	})
}

// NewDeterministicPrebuiltExecutorFactory builds the prebuilt-schedule
// deterministic executor described in
// doc/prebuilt_schedule_deterministic_executor_design.md. It consumes the
// schedule previously installed via SetCurrentSchedule, partitioning into
// per-worker queues. A nil or missing schedule is reported as a parse-time
// ScheduleInvalidError.
func NewDeterministicPrebuiltExecutorFactory(cfg Config, b Builder) (Executor, error) {
	r, err := b.NewMVCCRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	schedule, err := takeCurrentSchedule()
	if err != nil {
		return nil, err
	}
	return newPrebuiltScheduleExecutor(cfg, r, schedule)
}

// NewBlockSTMExecutorFactory builds the research BlockSTM executor described
// in doc/block_stm_design.md. It refuses to run with anything other than the
// BaseTxnState contract: lazy-delta balance writes are an explicit non-goal
// for the baseline figure.
func NewBlockSTMExecutorFactory(cfg Config, b Builder) (Executor, error) {
	r, err := b.NewBlockSTMRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	return newBlockSTMExecutor(cfg, r)
}

func FactoryByType(executorType string) Factory {
	switch executorType {
	case ExecutorTypeDeterministic:
		return NewDeterministicExecutorFactory
	case ExecutorTypeDeterministicSharedGas:
		return NewDeterministicSharedGasExecutorFactory
	case ExecutorTypeDeterministicPrebuilt:
		return NewDeterministicPrebuiltExecutorFactory
	case ExecutorTypeSequentialValidate:
		return NewSequentialValidateExecutorFactory
	case ExecutorTypeSequentialValidateMVCC:
		return NewSequentialValidateMVCCExecutorFactory
	case ExecutorTypeSequential:
		return NewSequentialExecutorFactory
	case ExecutorTypeBlockSTM:
		return NewBlockSTMExecutorFactory
	case ExecutorTypeDeterministicBlockSTM:
		return NewDeterministicBlockSTMExecutorFactory
	case ExecutorTypeInformed:
		return NewInformedExecutorFactory
	default:
		return nil
	}
}

type TxIndexedError struct {
	Index int
	Err   error
}

func (e *TxIndexedError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("tx %d: %v", e.Index, e.Err)
}

func (e *TxIndexedError) Unwrap() error { return e.Err }

// slotMeta stores per-transaction scheduler state.
//
// The same struct is shared by both schedulers, but the invariants are
// executor-specific:
//   - sequential-validate primarily treats state as a ready/claimed/idle marker
//   - deterministic additionally requires the packed completion positions below
//     to be published before state transitions that expose the slot to peers
//
// In the deterministic executor:
//   - execCompletionPos stores the packed (workerGas, workerID) position at which
//     execution finished
//   - commitCompletionPos stores the packed (workerGas, workerID) position at
//     which validation/commit finished
type slotMeta struct {
	state               atomic.Uint64
	execCompletionPos   atomic.Uint64
	commitCompletionPos atomic.Uint64
	_                   [5]uint64 // padding to avoid false sharing
}

type slotData struct {
	data atomic.Pointer[txExecutionData]
	_    [7]uint64 // padding to avoid false sharing
}
