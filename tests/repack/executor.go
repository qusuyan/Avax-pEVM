package repack

import (
	"fmt"

	"github.com/ava-labs/avalanchego/graft/coreth/core"
	"github.com/ava-labs/avalanchego/graft/coreth/core/parallel"
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	ethparams "github.com/ava-labs/libevm/params"
)

type Executor struct {
	bc *core.BlockChain
}

// NewExecutor creates a speculative transaction executor on top of the given blockchain config.
func NewExecutor(bc *core.BlockChain) *Executor {
	return &Executor{bc: bc}
}

// ObserveCandidate executes a source transaction against the current repacked block state.
func (e *Executor) ObserveCandidate(
	header *types.Header,
	evm *vm.EVM,
	blockState parallel.BlockState,
	usedGas uint64,
	tx *types.Transaction,
	batchID uint64,
	sequence uint64,
	txIndex int,
) (Candidate, error) {
	if header == nil {
		return Candidate{}, fmt.Errorf("nil header")
	}
	if evm == nil {
		return Candidate{}, fmt.Errorf("nil evm")
	}
	if blockState == nil {
		return Candidate{}, fmt.Errorf("nil block state")
	}
	if tx == nil {
		return Candidate{}, fmt.Errorf("nil tx at sequence %d", sequence)
	}

	signer := types.MakeSigner(e.bc.Config(), header.Number, header.Time)
	txState := parallel.NewDeltaTxnState(blockState, tx.Hash(), int(sequence), 0, parallel.ERROR_VERSION)
	receipt, err := e.execute(uint(txIndex), evm, header, txState, usedGas, tx, signer)
	if err != nil {
		return Candidate{}, fmt.Errorf("execute tx %s for metadata: %w", tx.Hash(), err)
	}
	return Candidate{
		Tx:       tx,
		Metadata: TxMetadata{GasUsed: receipt.GasUsed, ReadSet: accessSetFromReadSet(txState.ReadSet()), WriteSet: accessSetFromWriteSet(txState.WriteSet())},
		BatchID:  batchID,
		Sequence: sequence,
		txState:  txState,
		receipt:  receipt,
	}, nil
}

func (e *Executor) execute(
	tid uint,
	evm *vm.EVM,
	header *types.Header,
	txState parallel.TxnState,
	usedGas uint64,
	tx *types.Transaction,
	signer types.Signer,
) (*types.Receipt, error) {
	msg, err := core.TransactionToMessage(tx, signer, header.BaseFee)
	if err != nil {
		return nil, err
	}
	evm.Reset(core.NewEVMTxContext(msg), txState)
	gp := new(core.GasPool).AddGas(tx.Gas())

	previousSkipRepackAccountChecks := core.SkipRepackAccountChecks
	core.SkipRepackAccountChecks = true
	defer func() {
		core.SkipRepackAccountChecks = previousSkipRepackAccountChecks
	}()
	result, err := core.ApplyMessage(evm, msg, gp)
	if err != nil {
		return nil, err
	}

	cumulativeGasUsed := usedGas + result.UsedGas
	receipt := &types.Receipt{Type: tx.Type(), CumulativeGasUsed: cumulativeGasUsed}
	if result.Failed() {
		receipt.Status = types.ReceiptStatusFailed
	} else {
		receipt.Status = types.ReceiptStatusSuccessful
	}
	receipt.TxHash = tx.Hash()
	receipt.GasUsed = result.UsedGas

	if tx.Type() == types.BlobTxType {
		receipt.BlobGasUsed = uint64(len(tx.BlobHashes()) * ethparams.BlobTxBlobGasPerBlob)
		receipt.BlobGasPrice = evm.Context.BlobBaseFee
	}
	if msg.To == nil {
		receipt.ContractAddress = crypto.CreateAddress(evm.TxContext.Origin, tx.Nonce())
	}
	receipt.Logs = txState.GetLogs(tx.Hash(), header.Number.Uint64(), header.Hash())
	receipt.Bloom = types.CreateBloom(types.Receipts{receipt})
	receipt.BlockHash = header.Hash()
	receipt.BlockNumber = header.Number
	receipt.TransactionIndex = tid
	return receipt, nil
}

func accessSetFromReadSet(readSet *parallel.TxReadSet) AccessSet {
	out := make(AccessSet)
	if readSet == nil {
		return out
	}
	readSet.Range(func(addr common.Address, reads parallel.AccountReadSet) bool {
		if _, ok := reads.ExistsVersion(); ok {
			out[existsAccessKey(addr)] = struct{}{}
		}
		reads.Range(func(key parallel.AccountFieldKey, _ parallel.VersionedValue) bool {
			out[objectAccessKey(addr, key)] = struct{}{}
			return true
		})
		return true
	})
	return out
}

func accessSetFromWriteSet(writeSet *parallel.TxWriteSet) AccessSet {
	out := make(AccessSet)
	if writeSet == nil {
		return out
	}
	writeSet.Range(func(addr common.Address, writes *parallel.AccountWriteSet) {
		if _, ok := writeSet.Lifecycle(addr); ok {
			out[existsAccessKey(addr)] = struct{}{}
		}
		writes.Range(func(key parallel.AccountFieldKey, _ *parallel.StateObjectValue) bool {
			out[objectAccessKey(addr, key)] = struct{}{}
			return true
		})
	})
	return out
}

func existsAccessKey(addr common.Address) string {
	return "exists:" + addr.Hex()
}

func objectAccessKey(addr common.Address, key parallel.AccountFieldKey) string {
	if key.Kind == parallel.StateObjectStorage {
		return fmt.Sprintf("object:%s:%d:%s", addr.Hex(), key.Kind, key.Slot.Hex())
	}
	return fmt.Sprintf("object:%s:%d", addr.Hex(), key.Kind)
}
