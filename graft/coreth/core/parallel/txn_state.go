package parallel

import (
	"strings"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
)

const (
	TxnStateTypeBase  = "base"
	TxnStateTypeDelta = "delta"
)

type TxnState interface {
	vm.StateDB
	Reset(base BlockState, txHash common.Hash, txIndex int, workerID int, nonce uint32)
	ReadSet() *TxReadSet
	WriteSet() *TxWriteSet
	CommitTxn() error
	GetLogs(hash common.Hash, blockNumber uint64, blockHash common.Hash) []*types.Log
}

type TxnStateFactory func(base BlockState, txHash common.Hash, txIndex int, workerID int, nonce uint32) TxnState

func NewParallelBaseTxnState(base BlockState, txHash common.Hash, txIndex int, workerID int, nonce uint32) TxnState {
	return NewBaseTxnState(base, txHash, txIndex, workerID, nonce)
}

func NewParallelDeltaTxnState(base BlockState, txHash common.Hash, txIndex int, workerID int, nonce uint32) TxnState {
	return NewDeltaTxnState(base, txHash, txIndex, workerID, nonce)
}

func NormalizeTxnStateType(txnStateType string) string {
	return strings.ToLower(strings.TrimSpace(txnStateType))
}

func TxnStateFactoryByType(txnStateType string) TxnStateFactory {
	switch NormalizeTxnStateType(txnStateType) {
	case TxnStateTypeBase:
		return NewParallelBaseTxnState
	case TxnStateTypeDelta:
		return NewParallelDeltaTxnState
	default:
		return nil
	}
}
