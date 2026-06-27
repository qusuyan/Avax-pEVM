package parallel

import (
	"fmt"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/libevm/stateconf"
)

// BlockState is the canonical block-level state used by parallel execution.
// It exposes versioned reads and deterministic write-set application.
type BlockState interface {
	Exists(addr common.Address, workerID int, snapshotVersion ObjectVersion) (*VersionedExistence, error)
	Read(addr common.Address, key AccountFieldKey, workerID int, snapshotVersion ObjectVersion) (*VersionedValue, error)
	Logs() []*types.Log
	ApplyWriteSet(txIndex int, version ObjectVersion, workerID int, ws *TxWriteSet) error
	AddLogs(txIndex int, workerID int, logs []*types.Log) error
	AddPreimages(txIndex int, workerID int, preimages map[common.Hash][]byte) error
	ValidateReadSet(rs *TxReadSet, snapshotVersion ObjectVersion, workerID int) bool
	WriteBack(deleteEmptyObjects bool) error
	Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error)
}

// CommitGasEstimator computes scheduler-accounting gas for a transaction's
// pending commit payload without mutating block state.
type CommitGasEstimator interface {
	EstimateCommitGas(ws *TxWriteSet, logs []*types.Log, preimages map[common.Hash][]byte) (uint64, error)
}

// ErrEstimateDependency is returned by a BlockState's Read/Exists method when
// the resolved view at the reader's snapshot version is shadowed by an
// Estimate marker from a prior transaction. The reader (BaseTxnState) catches
// this error, records BlockingTx on its txState, and falls through to default
// values; the executor then drops the speculative attempt and registers the
// dependency with the scheduler.
type ErrEstimateDependency struct {
	BlockingTx int
}

func (e *ErrEstimateDependency) Error() string {
	return fmt.Sprintf("block-stm: read shadowed by estimate from tx %d", e.BlockingTx)
}

// SequentialBlockState adapts state.StateDB to BlockState for phase-2 wiring.
// This is a placeholder implementation that treats all reads as committed and does not perform any validation,
// but it allows us to wire up the TxnState and test the plumbing of speculative execution.
type SequentialBlockState struct {
	base *state.StateDB
}

func NewSequentialBlockState(base *state.StateDB) *SequentialBlockState {
	return &SequentialBlockState{base: base}
}

func (b *SequentialBlockState) Exists(addr common.Address, _ int, _ ObjectVersion) (*VersionedExistence, error) {
	if b == nil || b.base == nil {
		return nil, fmt.Errorf("nil base state")
	}
	exists := b.base.Exist(addr)
	return &VersionedExistence{
		Exists:  exists,
		Version: COMMITTED_VERSION,
	}, nil
}

func (b *SequentialBlockState) Read(addr common.Address, key AccountFieldKey, _ int, _ ObjectVersion) (*VersionedValue, error) {
	if b == nil || b.base == nil {
		return nil, fmt.Errorf("nil base state")
	}
	switch key.Kind {
	case StateObjectBalance:
		return &VersionedValue{
			Value:   NewBalanceValue(b.base.GetBalance(addr)),
			Version: COMMITTED_VERSION,
		}, nil
	case StateObjectNonce:
		return &VersionedValue{
			Value:   NewNonceValue(b.base.GetNonce(addr)),
			Version: COMMITTED_VERSION,
		}, nil
	case StateObjectCodeHash:
		return &VersionedValue{
			Value:   NewCodeHashValue(b.base.GetCodeHash(addr)),
			Version: COMMITTED_VERSION,
		}, nil
	case StateObjectCode:
		return &VersionedValue{
			Value:   NewCodeValue(b.base.GetCode(addr)),
			Version: COMMITTED_VERSION,
		}, nil
	case StateObjectStorage:
		return &VersionedValue{
			Value:   NewStorageValue(b.base.GetState(addr, key.Slot, stateconf.SkipStateKeyTransformation())),
			Version: COMMITTED_VERSION,
		}, nil
	case StateObjectExtra:
		return &VersionedValue{
			Value:   NewExtraValue(b.base.GetExtra(addr)),
			Version: 0,
		}, nil
	default:
		return nil, fmt.Errorf("unknown state object kind: %d", key.Kind)
	}
}

func (b *SequentialBlockState) Logs() []*types.Log {
	return b.base.Logs()
}

func (b *SequentialBlockState) ApplyWriteSet(_ int, _ ObjectVersion, _ int, ws *TxWriteSet) error {
	if b == nil || b.base == nil || ws == nil {
		return nil
	}

	ws.Range(func(addr common.Address, writes *AccountWriteSet) {
		if writes.lifecycle == lifecycleCreated {
			// all writes before CreateAccount are cleared
			b.base.CreateAccount(addr)
		}

		if writes.balance != nil {
			if balanceWrite, ok := writes.balance.BalanceWrite(); ok {
				switch balanceWrite.Kind {
				case BalanceWriteSet:
					b.base.SetBalance(addr, &balanceWrite.Set)
				case BalanceWriteDelta:
					if balanceWrite.Delta.Negative {
						b.base.SubBalance(addr, &balanceWrite.Delta.Amount)
					} else {
						b.base.AddBalance(addr, &balanceWrite.Delta.Amount)
					}
				}
			}
		}

		if writes.nonce != nil {
			if nonce, ok := writes.nonce.Nonce(); ok {
				b.base.SetNonce(addr, nonce)
			}
		}

		if writes.code != nil {
			if code, ok := writes.code.Code(); ok {
				b.base.SetCode(addr, code)
			}
		}

		for slot, storageWrite := range writes.storage {
			if storageValue, ok := storageWrite.Storage(); ok {
				b.base.SetState(addr, slot, storageValue, stateconf.SkipStateKeyTransformation())
			}
		}

		if writes.extra != nil {
			if extra, ok := writes.extra.Extra(); ok {
				b.base.SetExtra(addr, extra)
			}
		}

		if writes.lifecycle == lifecycleDestructed || writes.lifecycle == lifecycleCreatedAndDestructed {
			// There will not be writes after SelfDestruct since writes will bring it back to life.
			b.base.SelfDestruct(addr)
		}
	})
	// Finalise per applied transaction, mirroring the canonical serial path
	// (core.applyTransaction -> statedb.Finalise(true), state_processor.go).
	// SelfDestruct only marks an object; the deletion (and EIP-158 empty-object
	// pruning) is realised at Finalise. Without this, a contract created and
	// self-destructed in one tx (EIP-6780, lifecycleCreatedAndDestructed) would
	// stay live and remain readable by later txs in the same block, baking a
	// wrong gas/state into the sealed (repacked) block. Used only by the repack
	// builder, which applies write sets one committed tx at a time in block order.
	b.base.Finalise(true)
	return nil
}

func (b *SequentialBlockState) AddLogs(_ int, _ int, logs []*types.Log) error {
	if b == nil || b.base == nil {
		return nil
	}
	for _, log := range logs {
		b.base.AddLog(log)
	}
	return nil
}

func (b *SequentialBlockState) AddPreimages(_ int, _ int, preimages map[common.Hash][]byte) error {
	if b == nil || b.base == nil {
		return nil
	}
	for hash, preimage := range preimages {
		b.base.AddPreimage(hash, preimage)
	}
	return nil
}

func (b *SequentialBlockState) ValidateReadSet(_ *TxReadSet, _ ObjectVersion, _ int) bool {
	return true
}

func (b *SequentialBlockState) WriteBack(bool) error {
	// No-op since this BlockState writes directly to the base StateDB.
	return nil
}

func (b *SequentialBlockState) Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error) {
	if b == nil || b.base == nil {
		return common.Hash{}, fmt.Errorf("nil base state")
	}
	return b.base.Commit(block, deleteEmptyObjects, opts...)
}

func (b *SequentialBlockState) EstimateCommitGas(*TxWriteSet, []*types.Log, map[common.Hash][]byte) (uint64, error) {
	return 0, nil
}

var _ BlockState = (*SequentialBlockState)(nil)
var _ CommitGasEstimator = (*SequentialBlockState)(nil)
