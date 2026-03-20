package parallel

import (
	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/types"
	"github.com/holiman/uint256"
)

type BalanceWriteKind uint8

const (
	BalanceWriteSet BalanceWriteKind = iota + 1
	BalanceWriteDelta
)

type BalanceDelta struct {
	Negative bool
	Amount   uint256.Int
}

type BalanceWrite struct {
	Kind  BalanceWriteKind
	Set   uint256.Int
	Delta BalanceDelta
}

// StateObjectKind identifies tx-local write-set object granularity.
type StateObjectKind uint8

const (
	StateObjectBalance StateObjectKind = iota + 1
	StateObjectNonce
	StateObjectCodeHash
	StateObjectCode
	StateObjectStorage
	StateObjectExtra
)

// AccountFieldKey identifies a single tracked object.
type AccountFieldKey struct {
	Kind StateObjectKind
	Slot common.Hash // Only used for storage keys.
}

func BalanceKey() AccountFieldKey {
	return AccountFieldKey{Kind: StateObjectBalance}
}

func NonceKey() AccountFieldKey {
	return AccountFieldKey{Kind: StateObjectNonce}
}

func CodeKey() AccountFieldKey {
	return AccountFieldKey{Kind: StateObjectCode}
}

func CodeHashKey() AccountFieldKey {
	return AccountFieldKey{Kind: StateObjectCodeHash}
}

func StorageKey(slot common.Hash) AccountFieldKey {
	return AccountFieldKey{Kind: StateObjectStorage, Slot: slot}
}

func ExtraKey() AccountFieldKey {
	return AccountFieldKey{Kind: StateObjectExtra}
}

// StateObjectValue stores the new value written for a state object.
type StateObjectValue struct {
	balance  *BalanceWrite
	nonce    *uint64
	codeHash *common.Hash
	code     []byte
	storage  *common.Hash
	extra    *types.StateAccountExtra
}

type ObjectVersion = uint64

const COMMITTED_VERSION ObjectVersion = 0
const ERROR_VERSION ObjectVersion = ^uint64(0) // Max uint64 to represent an error state.

type VersionedValue struct {
	Value   StateObjectValue
	Version ObjectVersion
}

type VersionedExistence struct {
	Exists  bool
	Version ObjectVersion
}

// NewBalanceValue is kept as a compatibility alias for absolute balance writes.
func NewBalanceValue(value *uint256.Int) StateObjectValue {
	return NewBalanceSetValue(value)
}

func NewBalanceSetValue(value *uint256.Int) StateObjectValue {
	setValue := uint256.Int{}
	if value != nil {
		setValue = *cloneU256(value)
	}
	return StateObjectValue{
		balance: &BalanceWrite{
			Kind: BalanceWriteSet,
			Set:  setValue,
		},
	}
}

func NewBalanceDeltaValue(negative bool, amount *uint256.Int) StateObjectValue {
	deltaAmount := uint256.Int{}
	if amount != nil {
		deltaAmount = *cloneU256(amount)
	}
	return StateObjectValue{
		balance: &BalanceWrite{
			Kind: BalanceWriteDelta,
			Delta: BalanceDelta{
				Negative: negative,
				Amount:   deltaAmount,
			},
		},
	}
}

func NewNonceValue(value uint64) StateObjectValue {
	return StateObjectValue{nonce: &value}
}

func NewCodeHashValue(value common.Hash) StateObjectValue {
	v := value
	return StateObjectValue{codeHash: &v}
}

func NewCodeValue(value []byte) StateObjectValue {
	return StateObjectValue{code: value}
}

func NewStorageValue(value common.Hash) StateObjectValue {
	v := value
	return StateObjectValue{storage: &v}
}

func NewExtraValue(value *types.StateAccountExtra) StateObjectValue {
	return StateObjectValue{extra: value}
}

func InitStateObjectValue(kind StateObjectKind) StateObjectValue {
	switch kind {
	case StateObjectBalance:
		return NewBalanceSetValue(uint256.NewInt(0))
	case StateObjectNonce:
		return NewNonceValue(0)
	case StateObjectCodeHash:
		return NewCodeHashValue(common.BytesToHash(types.EmptyCodeHash.Bytes()))
	case StateObjectCode:
		return NewCodeValue(nil)
	case StateObjectStorage:
		return NewStorageValue(common.Hash{})
	case StateObjectExtra:
		return NewExtraValue(nil)
	default:
		return StateObjectValue{}
	}
}

func (v StateObjectValue) Balance() (*uint256.Int, bool) {
	if v.balance == nil {
		return nil, false
	}
	if v.balance.Kind != BalanceWriteSet {
		return nil, false
	}
	return cloneU256(&v.balance.Set), true
}

func (v StateObjectValue) BalanceWrite() (*BalanceWrite, bool) {
	if v.balance == nil {
		return nil, false
	}
	return cloneBalanceWrite(v.balance), true
}

func (v StateObjectValue) ResolveBalance(base *uint256.Int) (*uint256.Int, bool) {
	bw, ok := v.BalanceWrite()
	if !ok {
		return nil, false
	}
	return resolveBalanceWrite(base, bw), true
}

func (v StateObjectValue) Nonce() (uint64, bool) {
	if v.nonce == nil {
		return 0, false
	}
	return *v.nonce, true
}

func (v StateObjectValue) CodeHash() (common.Hash, bool) {
	if v.codeHash == nil {
		return common.Hash{}, false
	}
	return *v.codeHash, true
}

func (v StateObjectValue) Code() ([]byte, bool) {
	if v.code == nil {
		return nil, false
	}
	return v.code, true
}

func (v StateObjectValue) Storage() (common.Hash, bool) {
	if v.storage == nil {
		return common.Hash{}, false
	}
	return *v.storage, true
}

func (v StateObjectValue) Extra() (*types.StateAccountExtra, bool) {
	if v.extra == nil {
		return nil, false
	}
	return v.extra, true
}

type AccountLifecycle uint8

const (
	lifecycleCreated              AccountLifecycle = iota + 1 // exist: true, destructed: false
	lifecycleDestructed                                       // exist: unchange, destructed: true
	lifecycleCreatedAndDestructed                             // exist: true, destructed: true
	// Note: we don't need a lifecycle for DestructedAndCreated since an account destructed then created in the same transaction would
	// be the same as a created account except that its balance would be surely 0. In this case, the balance would be set to 0 during destruction,
	// and create will not change balance.
)

const lifecycleUndoAbsent AccountLifecycle = 0

// TxWriteSet captures keys mutated during a tx run and their new values.
type TxWriteSet struct {
	accounts map[common.Address]*AccountWriteSet
}

type AccountWriteSet struct {
	lifecycle AccountLifecycle
	balance   *StateObjectValue
	nonce     *StateObjectValue
	codeHash  *StateObjectValue
	code      *StateObjectValue
	extra     *StateObjectValue
	storage   map[common.Hash]StateObjectValue
}

func NewTxWriteSet() *TxWriteSet {
	return &TxWriteSet{
		accounts: make(map[common.Address]*AccountWriteSet),
	}
}

func (w *TxWriteSet) getOrCreateAccount(addr common.Address) *AccountWriteSet {
	if w.accounts == nil {
		w.accounts = make(map[common.Address]*AccountWriteSet)
	}
	account, ok := w.accounts[addr]
	if !ok {
		account = &AccountWriteSet{}
		w.accounts[addr] = account
	}
	return account
}

func (a *AccountWriteSet) isCreated() bool {
	return a.lifecycle == lifecycleCreated || a.lifecycle == lifecycleCreatedAndDestructed
}

func (a *AccountWriteSet) isEmpty() bool {
	return a != nil &&
		a.lifecycle == lifecycleUndoAbsent &&
		a.balance == nil &&
		a.nonce == nil &&
		a.codeHash == nil &&
		a.code == nil &&
		a.extra == nil &&
		len(a.storage) == 0
}

func (a *AccountWriteSet) get(key AccountFieldKey) (StateObjectValue, bool) {
	if a == nil {
		return StateObjectValue{}, false
	}
	switch key.Kind {
	case StateObjectBalance:
		if a.balance == nil {
			return StateObjectValue{}, false
		}
		return *a.balance, true
	case StateObjectNonce:
		if a.nonce == nil {
			return StateObjectValue{}, false
		}
		return *a.nonce, true
	case StateObjectCodeHash:
		if a.codeHash == nil {
			return StateObjectValue{}, false
		}
		return *a.codeHash, true
	case StateObjectCode:
		if a.code == nil {
			return StateObjectValue{}, false
		}
		return *a.code, true
	case StateObjectExtra:
		if a.extra == nil {
			return StateObjectValue{}, false
		}
		return *a.extra, true
	case StateObjectStorage:
		if a.storage == nil {
			return StateObjectValue{}, false
		}
		value, ok := a.storage[key.Slot]
		return value, ok
	default:
		return StateObjectValue{}, false
	}
}

func (a *AccountWriteSet) set(key AccountFieldKey, value StateObjectValue) {
	if a == nil {
		return
	}
	stored := value
	switch key.Kind {
	case StateObjectBalance:
		a.balance = &stored
	case StateObjectNonce:
		a.nonce = &stored
	case StateObjectCodeHash:
		a.codeHash = &stored
	case StateObjectCode:
		a.code = &stored
	case StateObjectExtra:
		a.extra = &stored
	case StateObjectStorage:
		if a.storage == nil {
			a.storage = make(map[common.Hash]StateObjectValue)
		}
		a.storage[key.Slot] = stored
	}
}

func (a *AccountWriteSet) delete(key AccountFieldKey) {
	if a == nil {
		return
	}
	switch key.Kind {
	case StateObjectBalance:
		a.balance = nil
	case StateObjectNonce:
		a.nonce = nil
	case StateObjectCodeHash:
		a.codeHash = nil
	case StateObjectCode:
		a.code = nil
	case StateObjectExtra:
		a.extra = nil
	case StateObjectStorage:
		if a.storage != nil {
			delete(a.storage, key.Slot)
		}
	}
}

// Add tracks that a key was written. Prefer Set for writes with value.
func (w *TxWriteSet) CreateAccount(addr common.Address) {
	// balance of the original account is carried over.
	account := w.getOrCreateAccount(addr)
	balance := account.balance
	// explicitly create a new write set so that the old write set can be safely stored in journal
	w.accounts[addr] = &AccountWriteSet{lifecycle: lifecycleCreated, balance: balance}
}

func (w *TxWriteSet) DestructAccount(addr common.Address) {
	account := w.getOrCreateAccount(addr)
	// Note: even if the account was created in the same transaction, we still want to mark it as self-destructed,
	// since CreateAccount can be called on an address with a non-empty account.
	if account.isCreated() {
		account.lifecycle = lifecycleCreatedAndDestructed
	} else {
		account.lifecycle = lifecycleDestructed
	}
	account.set(BalanceKey(), NewBalanceSetValue(&uint256.Int{}))
}

func (w *TxWriteSet) DestructAccount6780(addr common.Address) bool {
	// Only mark as self-destructed if the account was created in the same transaction.
	if lifecycle, exists := w.Lifecycle(addr); exists && lifecycle == lifecycleCreated {
		w.DestructAccount(addr)
		return true
	}
	return false
}

func (w *TxWriteSet) Lifecycle(addr common.Address) (AccountLifecycle, bool) {
	if w.accounts == nil {
		return lifecycleUndoAbsent, false
	}
	account, exists := w.accounts[addr]
	if !exists || account.lifecycle == lifecycleUndoAbsent {
		return lifecycleUndoAbsent, false
	}
	return account.lifecycle, true
}

func (w *TxWriteSet) SetLifecycle(addr common.Address, lifecycle AccountLifecycle) {
	account := w.getOrCreateAccount(addr)
	account.lifecycle = lifecycle
}

func (w *TxWriteSet) Set(addr common.Address, key AccountFieldKey, value StateObjectValue) {
	w.getOrCreateAccount(addr).set(key, value)
}

func (w *TxWriteSet) Delete(addr common.Address, key AccountFieldKey) {
	if w == nil || w.accounts == nil {
		return
	}
	account, ok := w.accounts[addr]
	if !ok {
		return
	}
	account.delete(key)
}

func (w *TxWriteSet) Get(addr common.Address, key AccountFieldKey) (StateObjectValue, bool) {
	if w == nil || w.accounts == nil {
		return StateObjectValue{}, false
	}
	account, ok := w.accounts[addr]
	if !ok {
		return StateObjectValue{}, false
	}
	// If the key is in the write set, return the value
	if value, ok := account.get(key); ok {
		return value, true
	}
	// If the key is not in the write set but the account is created in this transaction, return the default value for that key.
	if account.isCreated() && key.Kind != StateObjectBalance {
		// For created accounts, if the key is not set in the write set, we return the default value for that key.
		return InitStateObjectValue(key.Kind), true
	}
	return StateObjectValue{}, false
}

func (w *TxWriteSet) getAccountWriteSet(addr common.Address) *AccountWriteSet {
	if w == nil || w.accounts == nil {
		return nil
	}
	account, ok := w.accounts[addr]
	if !ok || account == nil {
		return nil
	}
	return account
}

func (w *TxWriteSet) SetAccountWriteSet(addr common.Address, acct *AccountWriteSet) {
	if w == nil {
		return
	}
	if acct == nil || acct.isEmpty() {
		delete(w.accounts, addr)
		return
	}
	w.accounts[addr] = acct
}

// Range iterates over write entries without copying the map.
func (w *TxWriteSet) Range(fn func(key common.Address, writes *AccountWriteSet)) {
	for addr, account := range w.accounts {
		if account == nil || account.isEmpty() {
			continue
		}
		fn(addr, account)
	}
}

type AccountReadSet struct {
	exists   *VersionedExistence
	balance  *VersionedValue
	nonce    *VersionedValue
	codeHash *VersionedValue
	code     *VersionedValue
	extra    *VersionedValue
	storage  map[common.Hash]VersionedValue
}

func (a AccountReadSet) Range(fn func(key AccountFieldKey, value VersionedValue) bool) {
	if a.balance != nil {
		if !fn(BalanceKey(), *a.balance) {
			return
		}
	}
	if a.nonce != nil {
		if !fn(NonceKey(), *a.nonce) {
			return
		}
	}
	if a.codeHash != nil {
		if !fn(CodeHashKey(), *a.codeHash) {
			return
		}
	}
	if a.code != nil {
		if !fn(CodeKey(), *a.code) {
			return
		}
	}
	if a.extra != nil {
		if !fn(ExtraKey(), *a.extra) {
			return
		}
	}
	for slot, value := range a.storage {
		if !fn(StorageKey(slot), value) {
			return
		}
	}
}

func (a AccountReadSet) ObjectCount() int {
	count := 0
	if a.balance != nil {
		count++
	}
	if a.nonce != nil {
		count++
	}
	if a.codeHash != nil {
		count++
	}
	if a.code != nil {
		count++
	}
	if a.extra != nil {
		count++
	}
	count += len(a.storage)
	return count
}

func (a AccountReadSet) HasObject(key AccountFieldKey) bool {
	switch key.Kind {
	case StateObjectBalance:
		return a.balance != nil
	case StateObjectNonce:
		return a.nonce != nil
	case StateObjectCodeHash:
		return a.codeHash != nil
	case StateObjectCode:
		return a.code != nil
	case StateObjectExtra:
		return a.extra != nil
	case StateObjectStorage:
		if a.storage == nil {
			return false
		}
		_, ok := a.storage[key.Slot]
		return ok
	default:
		return false
	}
}

type TxReadSet struct {
	accounts map[common.Address]AccountReadSet
}

func NewTxReadSet() *TxReadSet {
	return &TxReadSet{
		accounts: make(map[common.Address]AccountReadSet),
	}
}

func (r *TxReadSet) RecordAccountExistence(addr common.Address, exists bool, version ObjectVersion) {
	existsEntry := &VersionedExistence{
		Exists:  exists,
		Version: version,
	}
	account, ok := r.accounts[addr]
	if !ok {
		account = AccountReadSet{
			exists: existsEntry,
		}
		r.accounts[addr] = account
	} else {
		account.exists = existsEntry
		r.accounts[addr] = account
	}
}

func (r *TxReadSet) GetCachedAccountExistence(addr common.Address) (bool, bool) {
	if account, ok := r.accounts[addr]; ok {
		if account.exists != nil {
			return account.exists.Exists, true
		}
	}
	return false, false
}

// Insert the version for the given key and return the previous version if it exists and is different from the new version.
func (r *TxReadSet) RecordObjectVersion(addr common.Address, key AccountFieldKey, vv *VersionedValue) {
	account, ok := r.accounts[addr]
	if !ok {
		account = AccountReadSet{}
	}
	stored := *vv
	switch key.Kind {
	case StateObjectBalance:
		account.balance = &stored
	case StateObjectNonce:
		account.nonce = &stored
	case StateObjectCodeHash:
		account.codeHash = &stored
	case StateObjectCode:
		account.code = &stored
	case StateObjectExtra:
		account.extra = &stored
	case StateObjectStorage:
		if account.storage == nil {
			account.storage = make(map[common.Hash]VersionedValue)
		}
		account.storage[key.Slot] = stored
	}
	r.accounts[addr] = account
}

func (r *TxReadSet) GetCachedObjectVersion(addr common.Address, key AccountFieldKey) (*StateObjectValue, bool) {
	if account, ok := r.accounts[addr]; ok {
		switch key.Kind {
		case StateObjectBalance:
			if account.balance != nil {
				return &account.balance.Value, true
			}
		case StateObjectNonce:
			if account.nonce != nil {
				return &account.nonce.Value, true
			}
		case StateObjectCodeHash:
			if account.codeHash != nil {
				return &account.codeHash.Value, true
			}
		case StateObjectCode:
			if account.code != nil {
				return &account.code.Value, true
			}
		case StateObjectExtra:
			if account.extra != nil {
				return &account.extra.Value, true
			}
		case StateObjectStorage:
			if account.storage != nil {
				if vv, ok := account.storage[key.Slot]; ok {
					return &vv.Value, true
				}
			}
		}
	}
	return nil, false
}

func cloneU256(value *uint256.Int) *uint256.Int {
	if value == nil {
		return nil
	}
	return new(uint256.Int).Set(value)
}

func cloneStateObjectValue(value StateObjectValue) StateObjectValue {
	cloned := StateObjectValue{
		balance: cloneBalanceWrite(value.balance),
		code:    value.code,
		extra:   value.extra,
	}
	if value.nonce != nil {
		v := *value.nonce
		cloned.nonce = &v
	}
	if value.codeHash != nil {
		v := *value.codeHash
		cloned.codeHash = &v
	}
	if value.storage != nil {
		v := *value.storage
		cloned.storage = &v
	}
	return cloned
}

func cloneBalanceWrite(value *BalanceWrite) *BalanceWrite {
	if value == nil {
		return nil
	}
	cloned := &BalanceWrite{
		Kind: value.Kind,
		Set:  value.Set,
		Delta: BalanceDelta{
			Negative: value.Delta.Negative,
			Amount:   value.Delta.Amount,
		},
	}
	return cloned
}

func resolveBalanceWrite(base *uint256.Int, write *BalanceWrite) *uint256.Int {
	if write == nil {
		return nil
	}
	switch write.Kind {
	case BalanceWriteSet:
		return cloneU256(&write.Set)
	case BalanceWriteDelta:
		resolved := cloneU256(base)
		if resolved == nil {
			resolved = new(uint256.Int)
		}
		if write.Delta.Negative {
			return resolved.Sub(resolved, &write.Delta.Amount)
		}
		return resolved.Add(resolved, &write.Delta.Amount)
	default:
		return nil
	}
}

func mergeBalanceWrites(existing *BalanceWrite, incoming *BalanceWrite) (*BalanceWrite, bool) {
	if incoming == nil {
		return cloneBalanceWrite(existing), existing != nil
	}
	if existing == nil || incoming.Kind == BalanceWriteSet {
		return cloneBalanceWrite(incoming), true
	}
	if existing.Kind == BalanceWriteSet {
		resolved := resolveBalanceWrite(&existing.Set, incoming)
		return &BalanceWrite{
			Kind: BalanceWriteSet,
			Set:  *resolved,
		}, true
	}
	if existing.Delta.Negative == incoming.Delta.Negative {
		return &BalanceWrite{
			Kind: BalanceWriteDelta,
			Delta: BalanceDelta{
				Negative: existing.Delta.Negative,
				Amount:   *new(uint256.Int).Add(&existing.Delta.Amount, &incoming.Delta.Amount),
			},
		}, true
	}
	left := cloneU256(&existing.Delta.Amount)
	right := cloneU256(&incoming.Delta.Amount)
	cmp := left.Cmp(right)
	switch {
	case cmp == 0:
		return nil, false
	case cmp > 0:
		return &BalanceWrite{
			Kind: BalanceWriteDelta,
			Delta: BalanceDelta{
				Negative: existing.Delta.Negative,
				Amount:   *left.Sub(left, right),
			},
		}, true
	default:
		return &BalanceWrite{
			Kind: BalanceWriteDelta,
			Delta: BalanceDelta{
				Negative: incoming.Delta.Negative,
				Amount:   *right.Sub(right, left),
			},
		}, true
	}
}
