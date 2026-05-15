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
	ExecutorTypeSequential              = "sequential"
	ExecutorTypeSequentialValidate      = "sequential-validate"
	ExecutorTypeSequentialValidateMVCC  = "sequential-validate-mvcc"
	ExecutorTypeDeterministicMVCC       = "deterministic-mvcc"
	ExecutorTypeDeterministicMVCCPrebuilt = "deterministic-mvcc-prebuilt"
	ExecutorTypeBlockSTM                = "block-stm"
)

type Factory func(cfg Config, b Builder) (Executor, error)

type RunResult struct {
	Receipts                   types.Receipts
	FirstExecutionTimes        []time.Duration
	FirstExecFinish            time.Duration
	ReexecutionTimes           []time.Duration
	ReexecCounts               []int64
	ReadSetValidationTimes     []time.Duration
	WriteSetCommitTimes        []time.Duration
	FirstExecutionGasRatios    []float64
	ReadSetValidationGasRatios []float64
	ReexecutionGasRatios       []float64
	WriteSetCommitGasRatios    []float64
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

func NewDeterministicMVCCExecutorFactory(cfg Config, b Builder) (Executor, error) {
	r, err := b.NewMVCCRuntime()
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("nil runtime")
	}
	return newDeterministicExecutor(cfg, r)
}

// NewDeterministicMVCCPrebuiltExecutorFactory builds the prebuilt-schedule
// deterministic executor described in
// doc/prebuilt_schedule_deterministic_executor_design.md. It consumes the
// schedule previously installed via SetCurrentSchedule, partitioning into
// per-worker queues. A nil or missing schedule is reported as a parse-time
// ScheduleInvalidError.
func NewDeterministicMVCCPrebuiltExecutorFactory(cfg Config, b Builder) (Executor, error) {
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
	case ExecutorTypeDeterministicMVCC:
		return NewDeterministicMVCCExecutorFactory
	case ExecutorTypeDeterministicMVCCPrebuilt:
		return NewDeterministicMVCCPrebuiltExecutorFactory
	case ExecutorTypeSequentialValidate:
		return NewSequentialValidateExecutorFactory
	case ExecutorTypeSequentialValidateMVCC:
		return NewSequentialValidateMVCCExecutorFactory
	case ExecutorTypeSequential:
		return NewSequentialExecutorFactory
	case ExecutorTypeBlockSTM:
		return NewBlockSTMExecutorFactory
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
