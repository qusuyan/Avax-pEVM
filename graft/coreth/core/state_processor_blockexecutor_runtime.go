package core

import (
	stdctx "context"
	"fmt"
	"math/big"
	"runtime"

	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/avalanchego/graft/coreth/params"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	ethparams "github.com/ava-labs/libevm/params"
)

func newStateProcessorExecutorRuntimeBuilder(
	config *params.ChainConfig,
	chain ChainContext,
	block *types.Block,
	statedb *state.StateDB,
	vmCfg vm.Config,
	txStateFactory parallel.TxnStateFactory,
) parallel.RuntimeBuilder {
	header := block.Header()
	signer := types.MakeSigner(config, header.Number, header.Time)
	blockCtx := NewEVMBlockContext(header, chain, nil)
	deleteEmptyObjects := config.IsByzantium(header.Number) || config.IsEIP158(header.Number)
	parseTx := func(txIndex int, tx *types.Transaction) (any, error) {
		if tx == nil {
			return nil, fmt.Errorf("nil tx at index %d", txIndex)
		}
		msg, err := TransactionToMessage(tx, signer, header.BaseFee)
		if err != nil {
			return nil, err
		}
		return msg, nil
	}
	return parallel.DefaultRuntimeBuilder{
		StateDB:            statedb,
		Txs:                block.Transactions(),
		BlockGasLimit:      header.GasLimit,
		TxnStateFactory:    txStateFactory,
		ParallelWorkers:    vmCfg.ParallelExecutionWorkers,
		DeleteEmptyObjects: deleteEmptyObjects,
		NewWorkerEVM: func(workerID int, state vm.StateDB) (*vm.EVM, error) {
			workers := vmCfg.ParallelExecutionWorkers
			if workers <= 0 {
				workers = runtime.GOMAXPROCS(0)
				if workers <= 0 {
					workers = 1
				}
			}
			if workerID < 0 || workerID >= workers {
				return nil, fmt.Errorf("worker ID %d out of range [0,%d)", workerID, workers)
			}
			return vm.NewEVM(blockCtx, vm.TxContext{}, state, config, vmCfg), nil
		},
		ParseTx: parseTx,
		ExecuteTx: func(ctx stdctx.Context, workerID int, txIndex int, parsed any, txState parallel.TxnState, evm *vm.EVM, remainingGas uint64) (*parallel.ExecutionResult, error) {
			msg, ok := parsed.(*Message)
			if !ok || msg == nil {
				return nil, fmt.Errorf("unexpected parsed tx type %T", parsed)
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			gp := new(GasPool).AddGas(remainingGas)
			evm.Reset(NewEVMTxContext(msg), txState)
			result, err := ApplyMessage(evm, msg, gp)
			if err != nil {
				return &parallel.ExecutionResult{Err: err}, nil
			}
			return &parallel.ExecutionResult{
				GasUsed:       result.UsedGas,
				Failed:        result.Failed(),
				OpLatencyRows: evm.TakeOpLatencyTxRows(),
			}, nil
		},
		BuildReceipt: func(txIndex int, txState parallel.TxnState, exec *parallel.ExecutionResult, cumulativeGasUsed uint64) *types.Receipt {
			tx := block.Transactions()[txIndex]
			msgAny, err := parseTx(txIndex, tx)
			if err != nil {
				return nil
			}
			msg := msgAny.(*Message)
			receipt := &types.Receipt{
				Type:              tx.Type(),
				CumulativeGasUsed: cumulativeGasUsed,
				GasUsed:           exec.GasUsed,
				TxHash:            tx.Hash(),
				BlockHash:         block.Hash(),
				BlockNumber:       new(big.Int).Set(header.Number),
				TransactionIndex:  uint(txIndex),
			}
			if exec.Failed {
				receipt.Status = types.ReceiptStatusFailed
			} else {
				receipt.Status = types.ReceiptStatusSuccessful
			}
			if tx.Type() == types.BlobTxType {
				receipt.BlobGasUsed = uint64(len(tx.BlobHashes()) * ethparams.BlobTxBlobGasPerBlob)
				receipt.BlobGasPrice = blockCtx.BlobBaseFee
			}
			if msg.To == nil {
				receipt.ContractAddress = crypto.CreateAddress(msg.From, tx.Nonce())
			}
			receipt.Logs = txState.GetLogs(tx.Hash(), header.Number.Uint64(), block.Hash())
			receipt.Bloom = types.CreateBloom(types.Receipts{receipt})
			return receipt
		},
	}
}
