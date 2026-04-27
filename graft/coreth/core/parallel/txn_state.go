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
	Reset(base BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion ObjectVersion)
	// ValidateTxn re-resolves the recorded read set at the caller-supplied validation snapshot.
	// This is intentionally not the original execution snapshot: validation should observe
	// intervening commits that happened during speculative execution.
	ValidateTxn(snapshotVersion ObjectVersion, validateWorkerID int) (bool, error)
	// CommitTxn applies the write set, logs, and preimages to the BlockState.
	// commitWorkerID is the worker performing the commit (may differ from the
	// execution worker) and is used to advance that worker's gas clock.
	CommitTxn(commitVersion ObjectVersion, commitWorkerID int) error
	// EstimateCommitGas returns the scheduler-accounting gas for the pending
	// commit payload without publishing any writes, logs, or preimages.
	EstimateCommitGas() (uint64, error)
	GetLogs(hash common.Hash, blockNumber uint64, blockHash common.Hash) []*types.Log
}

type TxnStateFactory func(base BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion ObjectVersion) TxnState

func NewParallelBaseTxnState(base BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion ObjectVersion) TxnState {
	return NewBaseTxnState(base, txHash, txIndex, workerID, snapshotVersion)
}

func NewParallelDeltaTxnState(base BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion ObjectVersion) TxnState {
	return NewDeltaTxnState(base, txHash, txIndex, workerID, snapshotVersion)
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
