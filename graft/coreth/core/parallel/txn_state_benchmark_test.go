package parallel

import (
	"testing"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/holiman/uint256"
)

type benchmarkBalanceBlockState struct {
	balance *uint256.Int
}

func (b *benchmarkBalanceBlockState) Exists(addr common.Address, _ int, _ ObjectVersion) (*VersionedExistence, error) {
	return &VersionedExistence{Exists: true, Version: COMMITTED_VERSION}, nil
}

func (b *benchmarkBalanceBlockState) Read(addr common.Address, key AccountFieldKey, _ int, _ ObjectVersion) (*VersionedValue, error) {
	switch key.Kind {
	case StateObjectBalance:
		return &VersionedValue{Value: NewBalanceSetValue(b.balance), Version: COMMITTED_VERSION}, nil
	case StateObjectNonce:
		return &VersionedValue{Value: NewNonceValue(0), Version: COMMITTED_VERSION}, nil
	case StateObjectCodeHash:
		return &VersionedValue{Value: NewCodeHashValue(common.Hash{}), Version: COMMITTED_VERSION}, nil
	case StateObjectCode:
		return &VersionedValue{Value: NewCodeValue(nil), Version: COMMITTED_VERSION}, nil
	case StateObjectStorage:
		return &VersionedValue{Value: NewStorageValue(common.Hash{}), Version: COMMITTED_VERSION}, nil
	case StateObjectExtra:
		return &VersionedValue{Value: NewExtraValue(nil), Version: COMMITTED_VERSION}, nil
	default:
		return nil, nil
	}
}

func (b *benchmarkBalanceBlockState) Logs() []*types.Log { return nil }

func (b *benchmarkBalanceBlockState) ApplyWriteSet(int, ObjectVersion, int, *TxWriteSet) error {
	return nil
}

func (b *benchmarkBalanceBlockState) AddLogs(int, int, []*types.Log) error { return nil }

func (b *benchmarkBalanceBlockState) AddPreimages(int, int, map[common.Hash][]byte) error {
	return nil
}

func (b *benchmarkBalanceBlockState) ValidateReadSet(*TxReadSet, ObjectVersion, int) bool {
	return true
}

func (b *benchmarkBalanceBlockState) WriteBack(bool) error { return nil }

func (b *benchmarkBalanceBlockState) Commit(uint64, bool, ...stateconf.StateDBCommitOption) (common.Hash, error) {
	return common.Hash{}, nil
}

func BenchmarkTxnStateBalanceTransferSequence(b *testing.B) {
	addr1 := common.HexToAddress("0x1")
	addr2 := common.HexToAddress("0x2")
	subAmount := &uint256.Int{1000, 0, 0, 0}
	addAmount := &uint256.Int{1000, 0, 0, 0}
	baseState := &benchmarkBalanceBlockState{
		balance: &uint256.Int{2000, 0, 0, 0},
	}
	txHash := common.HexToHash("0x1234")

	b.Run("base", func(b *testing.B) {
		tx := NewBaseTxnState(baseState, txHash, 0, 0, ERROR_VERSION)
		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			tx.Reset(baseState, txHash, 0, 0, ERROR_VERSION)
			_ = tx.GetBalance(addr1)
			tx.SubBalance(addr1, subAmount)
			tx.AddBalance(addr2, addAmount)
			tx.SubBalance(addr1, subAmount)
			tx.AddBalance(addr2, addAmount)
		}
	})

	b.Run("delta", func(b *testing.B) {
		tx := NewDeltaTxnState(baseState, txHash, 0, 0, ERROR_VERSION)
		b.ReportAllocs()
		b.ResetTimer()

		for i := 0; i < b.N; i++ {
			tx.Reset(baseState, txHash, 0, 0, ERROR_VERSION)
			_ = tx.GetBalance(addr1)
			tx.SubBalance(addr1, subAmount)
			tx.AddBalance(addr2, addAmount)
			tx.SubBalance(addr1, subAmount)
			tx.AddBalance(addr2, addAmount)
		}
	})
}
