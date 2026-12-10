package parallel

import (
	"context"
	"fmt"
	"runtime"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/params"
)

// Runtime contains immutable block execution inputs plus helper callbacks.
// Executors own the mutable tx/worker state built on top of this runtime.
type Runtime struct {
	Txs           types.Transactions
	BlockState    BlockState
	BlockGasLimit uint64
	// Rules holds the chain rules active for the block being executed.
	// Used to look up fork-correct scheduler-accounting gas costs.
	Rules           params.Rules
	TxnStateFactory TxnStateFactory
	NewWorkerEVM    func(workerID int, state vm.StateDB) (*vm.EVM, error)
	ParseTx         func(txIndex int, tx *types.Transaction) (any, error)
	ExecuteTx       func(ctx context.Context, workerID int, txIndex int, parsed any, txState TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error)
	BuildReceipt    func(txIndex int, txState TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt
	WriteBack       func() error
}

type ExecutionResult struct {
	GasUsed uint64
	Failed  bool
	Err     error
	// OpLatencyRows is the tally of the rows that the transaction's
	// per-instruction latency profile recorded, if tallied; see
	// [vm.OpLatencyTxRows].
	OpLatencyRows *vm.OpLatencyTxRows
}

type RuntimeBuilder interface {
	NewLastWriterWinsRuntime() (*Runtime, error)
	NewMVCCRuntime() (*Runtime, error)
	NewBlockSTMRuntime() (*Runtime, error)
}

type DefaultRuntimeBuilder struct {
	StateDB            *state.StateDB
	Txs                types.Transactions
	BlockGasLimit      uint64
	Rules              params.Rules
	TxnStateFactory    TxnStateFactory
	ParallelWorkers    int
	DeleteEmptyObjects bool
	NewWorkerEVM       func(workerID int, state vm.StateDB) (*vm.EVM, error)
	ParseTx            func(txIndex int, tx *types.Transaction) (any, error)
	ExecuteTx          func(ctx context.Context, workerID int, txIndex int, parsed any, txState TxnState, evm *vm.EVM, remainingGas uint64) (*ExecutionResult, error)
	BuildReceipt       func(txIndex int, txState TxnState, exec *ExecutionResult, cumulativeGasUsed uint64) *types.Receipt
}

func (b DefaultRuntimeBuilder) NewLastWriterWinsRuntime() (*Runtime, error) {
	pricer, _ := NewDefaultStateAccessGasPricer(b.Rules)
	blockState := NewStateDBLastWriterBlockState(b.StateDB, b.txHashes(), b.normalizeWorkerCount(), pricer)
	return b.newRuntime(blockState)
}

func (b DefaultRuntimeBuilder) NewMVCCRuntime() (*Runtime, error) {
	pricer, _ := NewDefaultStateAccessGasPricer(b.Rules)
	blockState := NewStateDBMVCCBlockState(b.StateDB, b.txHashes(), b.normalizeWorkerCount(), pricer)
	return b.newRuntime(blockState)
}

// NewBlockSTMRuntime builds a Runtime backed by StateDBBlockSTMBlockState.
// Honors the caller's TxnStateFactory: the BlockSTM block state aggregates
// Set/Delta entries via mergeBalanceWrites and validates them with both
// version and value comparison (see doc/block_stm_delta_design.md), so both
// NewParallelBaseTxnState and NewParallelDeltaTxnState are valid choices.
func (b DefaultRuntimeBuilder) NewBlockSTMRuntime() (*Runtime, error) {
	blockState := NewStateDBBlockSTMBlockState(b.StateDB, b.txHashes(), b.normalizeWorkerCount())
	return b.newRuntime(blockState)
}

func (b DefaultRuntimeBuilder) newRuntime(blockState BlockState) (*Runtime, error) {
	if b.TxnStateFactory == nil {
		b.TxnStateFactory = NewParallelDeltaTxnState
	}
	if b.NewWorkerEVM == nil {
		return nil, fmt.Errorf("nil worker EVM factory")
	}
	if b.ParseTx == nil {
		return nil, fmt.Errorf("nil tx parser")
	}
	if b.ExecuteTx == nil {
		return nil, fmt.Errorf("nil tx executor")
	}
	if b.BuildReceipt == nil {
		return nil, fmt.Errorf("nil receipt builder")
	}
	return &Runtime{
		Txs:             b.Txs,
		BlockState:      blockState,
		BlockGasLimit:   b.BlockGasLimit,
		TxnStateFactory: b.TxnStateFactory,
		NewWorkerEVM:    b.NewWorkerEVM,
		ParseTx:         b.ParseTx,
		ExecuteTx:       b.ExecuteTx,
		BuildReceipt:    b.BuildReceipt,
		WriteBack: func() error {
			return blockState.WriteBack(b.DeleteEmptyObjects)
		},
	}, nil
}

func (b DefaultRuntimeBuilder) txHashes() []common.Hash {
	txHashes := make([]common.Hash, len(b.Txs))
	for i, tx := range b.Txs {
		txHashes[i] = tx.Hash()
	}
	return txHashes
}

func (b DefaultRuntimeBuilder) normalizeWorkerCount() int {
	if b.ParallelWorkers > 0 {
		return b.ParallelWorkers
	}
	n := runtime.GOMAXPROCS(0)
	if n <= 0 {
		return 1
	}
	return n
}
