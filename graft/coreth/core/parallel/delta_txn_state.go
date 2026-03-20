package parallel

import (
	"bytes"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/holiman/uint256"
)

type DeltaTxnState struct {
	*TxnState
}

var _ vm.StateDB = (*DeltaTxnState)(nil)

func NewDeltaTxnState(base BlockState, txHash common.Hash, txIndex int, workerID int, nonce uint32) *DeltaTxnState {
	return &DeltaTxnState{
		TxnState: NewTxnState(base, txHash, txIndex, workerID, nonce),
	}
}

func (t *DeltaTxnState) SetBalance(addr common.Address, value *uint256.Int) {
	t.write(addr, BalanceKey(), NewBalanceSetValue(value))
}

func (t *DeltaTxnState) AddBalance(addr common.Address, amount *uint256.Int) {
	t.mergeBalanceDelta(addr, false, amount)
}

func (t *DeltaTxnState) SubBalance(addr common.Address, amount *uint256.Int) {
	t.mergeBalanceDelta(addr, true, amount)
}

func (t *DeltaTxnState) GetBalance(addr common.Address) *uint256.Int {
	key := BalanceKey()
	if value, ok := t.writeSet.Get(addr, key); ok {
		if write, ok := value.BalanceWrite(); ok {
			switch write.Kind {
			case BalanceWriteSet:
				return cloneU256(&write.Set)
			case BalanceWriteDelta:
				baseBalance := new(uint256.Int)
				baseValue, err := t.readFromBase(addr, key)
				if err != nil {
					return uint256.NewInt(0)
				}
				if balance, ok := baseValue.Balance(); ok {
					baseBalance = balance
				}
				resolved := resolveBalanceWrite(baseBalance, write)
				t.writeSet.Set(addr, key, NewBalanceSetValue(resolved))
				return resolved
			}
		}
	}
	value, err := t.readFromBase(addr, key)
	if err != nil {
		return uint256.NewInt(0)
	}
	if balance, ok := value.Balance(); ok {
		return balance
	}
	return uint256.NewInt(0)
}

// This function is copied from TxnState so that Empty will call GetBalance of DeltaTxnState
func (t *DeltaTxnState) Empty(addr common.Address) bool {
	if !t.Exist(addr) {
		return true
	}
	// 1. check if the balance is zero
	if !t.GetBalance(addr).IsZero() {
		return false
	}
	// 2. check if the nonce is zero
	if t.GetNonce(addr) != 0 {
		return false
	}
	// 3. check if the code is non-empty (non-empty code makes account non-empty)
	if !bytes.Equal(t.GetCodeHash(addr).Bytes(), types.EmptyCodeHash.Bytes()) {
		return false
	}
	// 4. check if extra is empty
	if extra := t.GetExtra(addr); extra != nil && !extra.IsZero() {
		return false
	}
	return true
}

func (t *DeltaTxnState) mergeBalanceDelta(addr common.Address, negative bool, amount *uint256.Int) {
	if !t.Exist(addr) {
		t.CreateAccount(addr)
	}
	if amount == nil || amount.IsZero() {
		return
	}
	key := BalanceKey()
	incomingWrite := &BalanceWrite{
		Kind: BalanceWriteDelta,
		Delta: BalanceDelta{
			Negative: negative,
			Amount:   *cloneU256(amount),
		},
	}
	if current, ok := t.writeSet.Get(addr, key); ok {
		currentWrite, ok := current.BalanceWrite()
		if !ok {
			t.recordWriteUndo(addr, key)
			t.writeSet.Set(addr, key, StateObjectValue{balance: incomingWrite})
			return
		}
		merged, keep := mergeBalanceWrites(currentWrite, incomingWrite)
		t.recordWriteUndo(addr, key)
		if keep {
			t.writeSet.Set(addr, key, StateObjectValue{balance: merged})
		} else {
			t.writeSet.Delete(addr, key)
		}
		return
	}
	t.recordWriteUndo(addr, key)
	t.writeSet.Set(addr, key, StateObjectValue{balance: incomingWrite})
}
