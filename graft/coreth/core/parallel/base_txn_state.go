package parallel

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/core/vm"
	"github.com/ava-labs/libevm/crypto"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/ava-labs/libevm/params"
	"github.com/holiman/uint256"
)

// BaseTxnState is a transaction-local state overlay with read/write tracking.
// Reads check local writes first, then fallback to wrapped canonical state.
type BaseTxnState struct {
	// transaction identity
	base            BlockState
	txHash          common.Hash
	txIndex         int
	workerID        int
	snapshotVersion ObjectVersion

	// read/write tracking for state objects
	writeSet *TxWriteSet
	readSet  *TxReadSet

	// Snapshots for transactional rollback during EVM execution.
	journal   []txnUndo
	snapshots []int

	// These never have conflicts with other transactions (write-only)
	// but we need to write them back to block state at the end of transaction execution.
	logs     []*types.Log
	preimage map[common.Hash][]byte

	// These are per-transaction
	refund      uint64
	refundPanic string
	transient   state.TransientStorage
	accessList  *state.AccessList

	// pendingDep is the txIndex of the earliest predecessor whose Estimate
	// shadowed a Read during this execution attempt, or -1 if none. The EVM
	// runs single-threaded per tx so no synchronization is needed. The
	// executor consumes this via TakePendingDep after execution returns and
	// drops the speculative attempt when set.
	pendingDep int
}

type txnUndo interface {
	undo(*BaseTxnState)
}

type undoWriteSetEntry struct {
	addr common.Address
	key  AccountFieldKey
	prev *StateObjectValue
}

func (u undoWriteSetEntry) undo(t *BaseTxnState) {
	if u.prev == nil {
		t.writeSet.Delete(u.addr, u.key)
		return
	}
	t.writeSet.Set(u.addr, u.key, u.prev)
}

type undoCreateAccount struct {
	addr common.Address
	prev *AccountWriteSet
}

func (u undoCreateAccount) undo(t *BaseTxnState) {
	t.writeSet.SetAccountWriteSet(u.addr, u.prev)
}

type undoDestructAccount struct {
	addr        common.Address
	prevExists  AccountLifecycle
	prevBalance *StateObjectValue
}

func (u undoDestructAccount) undo(t *BaseTxnState) {
	t.writeSet.SetLifecycle(u.addr, u.prevExists)
	if u.prevBalance == nil {
		t.writeSet.Delete(u.addr, BalanceKey())
		return
	}
	t.writeSet.Set(u.addr, BalanceKey(), u.prevBalance)
}

type undoLogAppend struct{}

func (undoLogAppend) undo(t *BaseTxnState) {
	t.logs = t.logs[:len(t.logs)-1]
}

type undoPreimageAdd struct {
	hash common.Hash
}

func (u undoPreimageAdd) undo(t *BaseTxnState) {
	delete(t.preimage, u.hash)
}

type undoRefund struct {
	prev uint64
}

func (u undoRefund) undo(t *BaseTxnState) {
	t.refund = u.prev
}

type undoRefundPanic struct {
}

func (u undoRefundPanic) undo(t *BaseTxnState) {
	t.refundPanic = ""
}

type undoTransientState struct {
	addr common.Address
	key  common.Hash
	prev common.Hash
}

func (u undoTransientState) undo(t *BaseTxnState) {
	t.transient.Set(u.addr, u.key, u.prev)
}

type undoAccessListAddressAdd struct {
	addr common.Address
}

func (u undoAccessListAddressAdd) undo(t *BaseTxnState) {
	t.accessList.DeleteAddress(u.addr)
}

type undoAccessListSlotAdd struct {
	addr common.Address
	slot common.Hash
}

func (u undoAccessListSlotAdd) undo(t *BaseTxnState) {
	t.accessList.DeleteSlot(u.addr, u.slot)
}

var _ vm.StateDB = (*BaseTxnState)(nil)
var _ TxnState = (*BaseTxnState)(nil)

func NewBaseTxnState(base BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion ObjectVersion) *BaseTxnState {
	t := &BaseTxnState{
		writeSet: NewTxWriteSet(),
		readSet:  NewTxReadSet(),
	}
	t.Reset(base, txHash, txIndex, workerID, snapshotVersion)
	return t
}

func (t *BaseTxnState) Reset(base BlockState, txHash common.Hash, txIndex int, workerID int, snapshotVersion ObjectVersion) {
	t.base = base
	t.txHash = txHash
	t.txIndex = txIndex
	t.workerID = workerID
	t.snapshotVersion = snapshotVersion
	t.pendingDep = -1

	t.writeSet.Reset()
	t.readSet.Reset()
	t.journal = t.journal[:0]
	t.snapshots = t.snapshots[:0]
	t.logs = t.logs[:0]

	if t.preimage != nil {
		clear(t.preimage)
	}
	t.refund = 0
	t.refundPanic = ""

	t.resetTransientStorage()
	if t.accessList != nil {
		t.accessList.Reset()
	}
}

func (t *BaseTxnState) TxHash() common.Hash {
	return t.txHash
}

func (t *BaseTxnState) TxIndex() int {
	return t.txIndex
}

func (t *BaseTxnState) WorkerID() int {
	return t.workerID
}

// recordEstimateDep stores the txIndex of the predecessor whose Estimate
// shadowed a Read. First-wins: subsequent estimates encountered during the
// same execution attempt are ignored because the executor will discard this
// attempt and re-drive once the recorded blocker publishes a non-estimate
// incarnation. Non-estimate errors are ignored here.
func (t *BaseTxnState) recordEstimateDep(err error) {
	if t.pendingDep >= 0 {
		return
	}
	var depErr *ErrEstimateDependency
	if errors.As(err, &depErr) {
		t.pendingDep = depErr.BlockingTx
	}
}

// TakePendingDep clears and returns any estimate dependency recorded during
// the current execution attempt. (txIndex, true) means a predecessor's
// Estimate shadowed a Read; (0, false) means execution wasn't blocked on an
// estimate. The executor calls this after ExecuteTx returns and drops the
// speculative attempt when blocked is true.
func (t *BaseTxnState) TakePendingDep() (int, bool) {
	if t.pendingDep < 0 {
		return 0, false
	}
	dep := t.pendingDep
	t.pendingDep = -1
	return dep, true
}

func (t *BaseTxnState) ReadSet() *TxReadSet {
	return t.readSet
}

func (t *BaseTxnState) WriteSet() *TxWriteSet {
	return t.writeSet
}

func (t *BaseTxnState) ValidateTxn(snapshotVersion ObjectVersion, validateWorkerID int) (bool, error) {
	return t.base.ValidateReadSet(t.readSet, snapshotVersion, validateWorkerID), nil
}

func (t *BaseTxnState) CommitTxn(commitVersion ObjectVersion, commitWorkerID int) error {
	if t.base == nil {
		return fmt.Errorf("nil base state")
	}
	if t.refundPanic != "" {
		panic(t.refundPanic)
	}
	if err := t.base.ApplyWriteSet(t.txIndex, commitVersion, commitWorkerID, t.writeSet); err != nil {
		return err
	}
	if err := t.base.AddLogs(t.txIndex, commitWorkerID, t.logs); err != nil {
		return err
	}
	if err := t.base.AddPreimages(t.txIndex, commitWorkerID, t.preimage); err != nil {
		return err
	}
	return nil
}

func (t *BaseTxnState) EstimateCommitGas() (uint64, error) {
	if t == nil || t.base == nil {
		return 0, nil
	}
	estimator, ok := t.base.(CommitGasEstimator)
	if !ok {
		return 0, nil
	}
	return estimator.EstimateCommitGas(t.writeSet, t.logs, t.preimage)
}

// This function is used for testing purposes
func (t *BaseTxnState) Finalise(deleteEmptyObjects bool) {
	if err := t.CommitTxn(ERROR_VERSION, t.workerID); err != nil {
		panic(err)
	}
}

func (t *BaseTxnState) CreateAccount(addr common.Address) {
	t.recordCreateAccountUndo(addr)
	t.writeSet.CreateAccount(addr)
}

func (t *BaseTxnState) SetBalance(addr common.Address, value *uint256.Int) {
	newVal := NewBalanceValue(value)
	t.write(addr, BalanceKey(), &newVal)
}

func (t *BaseTxnState) SubBalance(addr common.Address, amount *uint256.Int) {
	if amount == nil || amount.IsZero() {
		return
	}
	current := t.GetBalance(addr)
	next := new(uint256.Int).Sub(current, amount)
	t.SetBalance(addr, next)
}

func (t *BaseTxnState) AddBalance(addr common.Address, amount *uint256.Int) {
	if amount == nil || amount.IsZero() {
		return
	}
	current := t.GetBalance(addr) // 0 if the account doesn't exist
	next := new(uint256.Int).Add(current, amount)
	t.SetBalance(addr, next) // if account doesn't exist, create the account and set balance to amount
}

func (t *BaseTxnState) GetBalance(addr common.Address) *uint256.Int {
	if value, err := t.read(addr, BalanceKey()); err == nil {
		if balance, ok := value.Balance(); ok {
			return balance
		}
	}
	return &DEFAULT_BALANCE
}

func (t *BaseTxnState) GetNonce(addr common.Address) uint64 {
	if value, err := t.read(addr, NonceKey()); err == nil {
		if nonce, ok := value.Nonce(); ok {
			return nonce
		}
	}
	return DEFAULT_NONCE
}

func (t *BaseTxnState) SetNonce(addr common.Address, nonce uint64) {
	newVal := NewNonceValue(nonce)
	t.write(addr, NonceKey(), &newVal)
}

func (t *BaseTxnState) GetCodeHash(addr common.Address) common.Hash {
	if value, err := t.read(addr, CodeHashKey()); err == nil {
		if codeHash, ok := value.CodeHash(); ok {
			return codeHash
		}
	}
	return DEFAULT_CODE_HASH
}

func (t *BaseTxnState) GetCode(addr common.Address) []byte {
	if value, err := t.read(addr, CodeKey()); err == nil {
		if code, ok := value.Code(); ok {
			return code
		}
	}
	return DEFAULT_CODE
}

func (t *BaseTxnState) SetCode(addr common.Address, code []byte) {
	codeHash := crypto.Keccak256Hash(code)
	newCodeVal := NewCodeValue(code)
	newCodeHashVal := NewCodeHashValue(codeHash)
	t.write(addr, CodeKey(), &newCodeVal)
	t.write(addr, CodeHashKey(), &newCodeHashVal)
}

func (t *BaseTxnState) GetCodeSize(addr common.Address) int {
	if value, err := t.read(addr, CodeKey()); err == nil {
		if code, ok := value.Code(); ok {
			return len(code)
		}
	}
	return len(DEFAULT_CODE)
}

func (t *BaseTxnState) AddRefund(gas uint64) {
	t.journal = append(t.journal, undoRefund{prev: t.refund})
	t.refund += gas
}

func (t *BaseTxnState) SubRefund(gas uint64) {
	t.journal = append(t.journal, undoRefund{prev: t.refund})
	if gas > t.refund {
		if t.refundPanic == "" {
			t.journal = append(t.journal, undoRefundPanic{})
			t.refundPanic = fmt.Sprintf("Refund counter below zero (gas: %d > refund: %d)", gas, t.refund)
		}
		return
	}
	t.refund -= gas
}

func (t *BaseTxnState) GetRefund() uint64 {
	return t.refund
}

func (t *BaseTxnState) GetCommittedState(addr common.Address, state_key common.Hash, opt ...stateconf.StateDBStateOption) common.Hash {
	// Commited state refers to the state before transaction execution - we directly query blockstate for data.
	// TODO(parallel): propagate read-version mismatches here instead of swallowing the error.
	// A speculative tx can otherwise continue after observing a newer committed value than the one
	// recorded in its read set; see TestTxnStateGetCommittedStateIgnoresVersionChange.
	canonicalKey := state.TransformStateKey(addr, state_key, opt...)
	value, _ := t.readFromBase(addr, StorageKey(canonicalKey))
	if value != nil {
		if storageValue, ok := value.Storage(); ok {
			return storageValue
		}
	}
	return DEFAULT_STORAGE
}

func (t *BaseTxnState) GetState(addr common.Address, key common.Hash, opt ...stateconf.StateDBStateOption) common.Hash {
	canonicalKey := state.TransformStateKey(addr, key, opt...)
	// TODO(parallel): propagate read-version mismatches here instead of swallowing the error.
	if value, err := t.read(addr, StorageKey(canonicalKey)); err == nil {
		if storageValue, ok := value.Storage(); ok {
			return storageValue
		}
	}
	return DEFAULT_STORAGE
}

func (t *BaseTxnState) SetState(addr common.Address, key, value common.Hash, opt ...stateconf.StateDBStateOption) {
	canonicalKey := state.TransformStateKey(addr, key, opt...)
	newVal := NewStorageValue(value)
	t.write(addr, StorageKey(canonicalKey), &newVal)
}

// Transient state are local to transaction and not tracked in read/write sets.
func (t *BaseTxnState) GetTransientState(addr common.Address, key common.Hash) common.Hash {
	return t.transient.Get(addr, key)
}

func (t *BaseTxnState) SetTransientState(addr common.Address, key, value common.Hash) {
	t.ensureTransientStorage()
	prev := t.transient.Get(addr, key)
	if prev == value {
		return
	}
	t.journal = append(t.journal, undoTransientState{
		addr: addr,
		key:  key,
		prev: prev,
	})
	t.transient.Set(addr, key, value)
}

func (t *BaseTxnState) SelfDestruct(addr common.Address) {
	t.recordDestructAccountUndo(addr)
	t.writeSet.DestructAccount(addr)
}

// Only checks if an account is marked as self-destructed in the current transaction
// If the account is destructed in another transaction, it is marked deleted and will not be considered HasSelfDestructed
func (t *BaseTxnState) HasSelfDestructed(addr common.Address) bool {
	if op, ok := t.writeSet.Lifecycle(addr); ok {
		return op == lifecycleDestructed || op == lifecycleCreatedAndDestructed
	}
	return false // accounts that do not exist in the first place are not considered self-destructed
}

// call SelfDestruct only if the txn is created in the current transaction
func (t *BaseTxnState) Selfdestruct6780(addr common.Address) {
	t.recordDestructAccountUndo(addr)
	t.writeSet.DestructAccount6780(addr)
}

func (t *BaseTxnState) Exist(addr common.Address) bool {
	if op, ok := t.writeSet.Lifecycle(addr); ok {
		if op == lifecycleCreated || op == lifecycleCreatedAndDestructed {
			return true
		}
		// a self-destructed account is considered existing until the end of block execution - we should query BlockState if the account exists
	}
	// check read set
	cached := t.readSet.GetExistsVersionCache(addr)
	if *cached != nil {
		return (*cached).Exists
	}
	// query block state - this will also record the existence and version in read set for future checks
	versionedExists, err := t.base.Exists(addr, t.workerID, t.snapshotVersion)
	if err != nil {
		t.recordEstimateDep(err)
		return DEFAULT_EXISTS
	}
	// record existence and version in read set for future checks to avoid hitting block state again
	*cached = versionedExists
	return versionedExists.Exists
}

func (t *BaseTxnState) Empty(addr common.Address) bool {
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

// access list is per-transaction and not tracked in read/write sets.
func (t *BaseTxnState) AddressInAccessList(addr common.Address) bool {
	if t.accessList == nil {
		return false
	}
	return t.accessList.ContainsAddress(addr)
}

func (t *BaseTxnState) SlotInAccessList(addr common.Address, slot common.Hash) (bool, bool) {
	if t.accessList == nil {
		return false, false
	}
	return t.accessList.Contains(addr, slot)
}

func (t *BaseTxnState) AddAddressToAccessList(addr common.Address) {
	t.ensureAccessList()
	if t.accessList.AddAddress(addr) {
		t.journal = append(t.journal, undoAccessListAddressAdd{addr: addr})
	}
}

func (t *BaseTxnState) AddSlotToAccessList(addr common.Address, slot common.Hash) {
	t.ensureAccessList()
	if addrAdded, slotAdded := t.accessList.AddSlot(addr, slot); addrAdded || slotAdded {
		if addrAdded {
			t.journal = append(t.journal, undoAccessListAddressAdd{addr: addr})
		}
		if slotAdded {
			t.journal = append(t.journal, undoAccessListSlotAdd{addr: addr, slot: slot})
		}
	}
}

func (t *BaseTxnState) Prepare(rules params.Rules, sender, coinbase common.Address, dst *common.Address, precompiles []common.Address, list types.AccessList) {
	if rules.IsBerlin {
		al := t.ensureAccessList()
		al.Reset()

		al.AddAddress(sender)
		if dst != nil {
			al.AddAddress(*dst)
			// If it's a create-tx, the destination will be added inside evm.create
		}
		for _, addr := range precompiles {
			al.AddAddress(addr)
		}
		for _, el := range list {
			al.AddAddress(el.Address)
			for _, key := range el.StorageKeys {
				al.AddSlot(el.Address, key)
			}
		}
		if rules.IsShanghai { // EIP-3651: warm coinbase
			al.AddAddress(coinbase)
		}
	}
	t.resetTransientStorage()
}

func (t *BaseTxnState) RevertToSnapshot(i int) {
	if i < 0 || i > len(t.snapshots) {
		panic(fmt.Errorf("invalid snapshot id %d", i))
	}
	target := 0
	if i > 0 {
		target = t.snapshots[i-1]
	}
	for j := len(t.journal) - 1; j >= target; j-- {
		t.journal[j].undo(t)
	}
	t.journal = t.journal[:target]
	t.snapshots = t.snapshots[:i]
}

func (t *BaseTxnState) Snapshot() int {
	t.snapshots = append(t.snapshots, len(t.journal))
	return len(t.snapshots)
}

func (t *BaseTxnState) AddLog(log *types.Log) {
	t.journal = append(t.journal, undoLogAppend{})
	log.TxHash = t.txHash
	log.TxIndex = uint(t.txIndex)
	t.logs = append(t.logs, log)
}

func (t *BaseTxnState) AddPreimage(hash common.Hash, preimage []byte) {
	if t.preimage == nil {
		t.preimage = make(map[common.Hash][]byte)
	}
	if _, exists := t.preimage[hash]; exists {
		return
	}
	t.journal = append(t.journal, undoPreimageAdd{hash: hash})
	copyPreimage := make([]byte, len(preimage))
	copy(copyPreimage, preimage)
	t.preimage[hash] = copyPreimage
}

// called only when finalizing a transaction - and only on the txn itself
// BaseTxnState can track its own logs and avoid writing back to BlockState - no synchronization needed
func (t *BaseTxnState) GetLogs(hash common.Hash, blockNumber uint64, blockHash common.Hash) []*types.Log {
	if hash != t.txHash {
		return nil
	}
	if len(t.logs) == 0 {
		return nil
	}
	out := append(make([]*types.Log, 0, len(t.logs)), t.logs...)
	for _, entry := range out {
		entry.BlockNumber = blockNumber
		entry.BlockHash = blockHash
	}
	return out
}

// deligate to block state - this is used for testing purposes
func (t *BaseTxnState) Logs() []*types.Log {
	return t.base.Logs()
}

// called only when writing a block back - so preimages won't have read-write conflicts.
func (t *BaseTxnState) Preimages() map[common.Hash][]byte {
	out := make(map[common.Hash][]byte, len(t.preimage))
	for hash, image := range t.preimage {
		copyImage := make([]byte, len(image))
		copy(copyImage, image)
		out[hash] = copyImage
	}
	return out
}

func (t *BaseTxnState) GetExtra(addr common.Address) *types.StateAccountExtra {
	if value, err := t.read(addr, ExtraKey()); err == nil {
		if extra, ok := value.Extra(); ok {
			return extra
		}
	}
	return DEFAULT_EXTRA
}

func (t *BaseTxnState) SetExtra(addr common.Address, extra *types.StateAccountExtra) {
	newVal := NewExtraValue(extra)
	t.write(addr, ExtraKey(), &newVal)
}

// For testing purposes - in the common case, BlockState will write changes back to database
func (t *BaseTxnState) Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error) {
	if err := t.CommitTxn(ERROR_VERSION, t.workerID); err != nil {
		return common.Hash{}, err
	}
	return t.base.Commit(block, deleteEmptyObjects, opts...)
}

func (t *BaseTxnState) readFromBase(addr common.Address, key AccountFieldKey) (*StateObjectValue, error) {
	cache := t.readSet.GetObjectVersionCache(addr, key)
	if *cache != nil {
		return &(*cache).Value, nil
	}
	vv, err := t.base.Read(addr, key, t.workerID, t.snapshotVersion)
	if err != nil {
		t.recordEstimateDep(err)
		return nil, err
	}
	*cache = vv
	return &vv.Value, nil
}

// TODO: we need to change StateDB interface so that we can propagate mismatching state reads up to the EVM execution for early termination.
// For now we just keep the first read version so that it will fail the validation check
func (t *BaseTxnState) read(addr common.Address, key AccountFieldKey) (*StateObjectValue, error) {
	// Check writeSet first
	if value := t.writeSet.Get(addr, key); value != nil {
		return value, nil
	}
	// Fallback to base state
	value, err := t.readFromBase(addr, key)
	return value, err
}

func (t *BaseTxnState) ensureAccessList() *state.AccessList {
	if t.accessList == nil {
		t.accessList = state.NewAccessList()
	}
	return t.accessList
}

func (t *BaseTxnState) ensureTransientStorage() {
	if t.transient == nil {
		t.transient = state.NewTransientStorage()
	}
}

func (t *BaseTxnState) resetTransientStorage() {
	if t.transient == nil {
		return
	}
	t.transient.Reset()
}

func (t *BaseTxnState) write(addr common.Address, key AccountFieldKey, value *StateObjectValue) {
	if !t.Exist(addr) {
		t.CreateAccount(addr)
	}
	t.recordWriteUndo(addr, key)
	t.writeSet.Set(addr, key, value)
}

func (t *BaseTxnState) recordCreateAccountUndo(addr common.Address) {
	prevAcct := t.writeSet.getAccountWriteSet(addr)
	t.journal = append(t.journal, undoCreateAccount{
		addr: addr,
		prev: prevAcct,
	})
}

func (t *BaseTxnState) recordDestructAccountUndo(addr common.Address) {
	acct := t.writeSet.getAccountWriteSet(addr)
	lifecycle := lifecycleUndoAbsent
	var prevBalance *StateObjectValue
	if acct != nil {
		lifecycle = acct.lifecycle
		prevBalance = acct.balance
	}
	t.journal = append(t.journal, undoDestructAccount{
		addr:        addr,
		prevExists:  lifecycle,
		prevBalance: prevBalance,
	})
}

func (t *BaseTxnState) recordWriteUndo(addr common.Address, key AccountFieldKey) {
	prev := t.writeSet.Get(addr, key)
	if prev == nil {
		t.journal = append(t.journal, undoWriteSetEntry{addr: addr, key: key})
		return
	}
	t.journal = append(t.journal, undoWriteSetEntry{addr: addr, key: key, prev: prev})
}

var _ TxnState = (*BaseTxnState)(nil)
