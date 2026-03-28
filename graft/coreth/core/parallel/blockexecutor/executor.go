package blockexecutor

import (
	"context"
	"fmt"
	"time"

	"github.com/ava-labs/libevm/core/types"
)

const (
	ExecutorTypeSequential         = "sequential"
	ExecutorTypeSequentialValidate = "sequential-validate"
)

type Factory func(cfg Config) Executor

type RunResult struct {
	Receipts            types.Receipts
	FirstExecutionTimes []time.Duration
	FirstExecFinish     time.Duration
	ReexecutionTimes    []time.Duration
	ReexecCounts        []int64
}

type Executor interface {
	Run(ctx context.Context, d Driver) (RunResult, error)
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
}

type Config struct {
	Workers int
}

func NewSequentialExecutorFactory(Config) Executor {
	return NewSequentialExecutor()
}

func NewSequentialValidateExecutorFactory(cfg Config) Executor {
	return NewSequentialValidateExecutor(cfg)
}

func FactoryByType(executorType string) Factory {
	switch executorType {
	case ExecutorTypeSequentialValidate:
		return NewSequentialValidateExecutorFactory
	case ExecutorTypeSequential:
		fallthrough
	default:
		return NewSequentialExecutorFactory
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
