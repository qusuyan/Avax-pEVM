package blockexecutor

import (
	"context"
	"fmt"
	"time"

	"github.com/ava-labs/libevm/core/types"
)

const (
	ExecutorTypeSequential             = "sequential"
	ExecutorTypeSequentialValidate     = "sequential-validate"
	ExecutorTypeSequentialValidateMVCC = "sequential-validate-mvcc"
)

type Factory func(cfg Config, b Builder) (Executor, error)

type RunResult struct {
	Receipts            types.Receipts
	FirstExecutionTimes []time.Duration
	FirstExecFinish     time.Duration
	ReexecutionTimes    []time.Duration
	ReexecCounts        []int64
}

type Executor interface {
	Run(ctx context.Context) (RunResult, error)
}

type TxResult struct {
	Receipt *types.Receipt
	Err     error
}

// Driver abstracts block execution operations so scheduler logic can be reused
// by multiple concrete executor designs.
type Driver interface {
	TxCount() int
	Execute(ctx context.Context, txIndex int, nonce uint32) error
	Validate(ctx context.Context, txIndex int) (bool, error)
	Commit(txIndex int) (*TxResult, error)
	WriteBack() error
}

type Builder interface {
	NewLastWriterWinsDriver() (Driver, error)
	NewMVCCDriver() (Driver, error)
}

type Config struct {
	Workers int
}

func NewSequentialExecutorFactory(_ Config, b Builder) (Executor, error) {
	d, err := b.NewLastWriterWinsDriver()
	if err != nil {
		return nil, err
	}
	return NewSequentialExecutor(d), nil
}

func NewSequentialValidateExecutorFactory(cfg Config, b Builder) (Executor, error) {
	d, err := b.NewLastWriterWinsDriver()
	if err != nil {
		return nil, err
	}
	return NewSequentialValidateExecutor(cfg, d), nil
}

func NewSequentialValidateMVCCExecutorFactory(cfg Config, b Builder) (Executor, error) {
	d, err := b.NewMVCCDriver()
	if err != nil {
		return nil, err
	}
	return NewSequentialValidateExecutor(cfg, d), nil
}

func FactoryByType(executorType string) Factory {
	switch executorType {
	case ExecutorTypeSequentialValidate:
		return NewSequentialValidateExecutorFactory
	case ExecutorTypeSequentialValidateMVCC:
		return NewSequentialValidateMVCCExecutorFactory
	case ExecutorTypeSequential:
		return NewSequentialExecutorFactory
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
