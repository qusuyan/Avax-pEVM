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

// StateObjectKey identifies a single tracked object.
type StateObjectKey struct {
	Kind    StateObjectKind
	Address common.Address
	Slot    common.Hash // Only used for storage keys.
}

func BalanceKey(addr common.Address) StateObjectKey {
	return StateObjectKey{Kind: StateObjectBalance, Address: addr}
}

func NonceKey(addr common.Address) StateObjectKey {
	return StateObjectKey{Kind: StateObjectNonce, Address: addr}
}

func CodeKey(addr common.Address) StateObjectKey {
	return StateObjectKey{Kind: StateObjectCode, Address: addr}
}

func CodeHashKey(addr common.Address) StateObjectKey {
	return StateObjectKey{Kind: StateObjectCodeHash, Address: addr}
}

func StorageKey(addr common.Address, slot common.Hash) StateObjectKey {
	return StateObjectKey{Kind: StateObjectStorage, Address: addr, Slot: slot}
}

func ExtraKey(addr common.Address) StateObjectKey {
	return StateObjectKey{Kind: StateObjectExtra, Address: addr}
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
	accountLifecycleChanges map[common.Address]AccountLifecycle
	writes                  map[StateObjectKey]StateObjectValue
}

func NewTxWriteSet() *TxWriteSet {
	return &TxWriteSet{
		accountLifecycleChanges: make(map[common.Address]AccountLifecycle),
		writes:                  make(map[StateObjectKey]StateObjectValue),
	}
}

// Add tracks that a key was written. Prefer Set for writes with value.
func (w *TxWriteSet) CreateAccount(addr common.Address) {
	if w.accountLifecycleChanges == nil {
		w.accountLifecycleChanges = make(map[common.Address]AccountLifecycle)
	}
	w.accountLifecycleChanges[addr] = lifecycleCreated
	// remove all writes to the account - we start with a clean slate for the created account
	for key := range w.writes {
		// balance of the original account will be carried over
		// if the account was previously self-destructed, its balance would have been set to 0, so we don't need to remove the balance write
		if key.Address == addr && key.Kind != StateObjectBalance {
			delete(w.writes, key)
		}
	}
}

func (w *TxWriteSet) DestructAccount(addr common.Address) {
	if w.accountLifecycleChanges == nil {
		w.accountLifecycleChanges = make(map[common.Address]AccountLifecycle)
	}
	// Note: even if the account was created in the same transaction, we still want to mark it as self-destructed,
	// since CreateAccount can be called on an address with a non-empty account.
	if w.IsCreated(addr) {
		w.accountLifecycleChanges[addr] = lifecycleCreatedAndDestructed
	} else {
		w.accountLifecycleChanges[addr] = lifecycleDestructed
	}
	w.writes[BalanceKey(addr)] = NewBalanceSetValue(new(uint256.Int))
}

func (w *TxWriteSet) DestructAccount6780(addr common.Address) {
	if w.accountLifecycleChanges == nil {
		w.accountLifecycleChanges = make(map[common.Address]AccountLifecycle)
	}
	// Only mark as self-destructed if the account was created in the same transaction.
	if lifecycle, exists := w.accountLifecycleChanges[addr]; exists && lifecycle == lifecycleCreated {
		w.DestructAccount(addr)
	}
}

func (w *TxWriteSet) IsCreated(addr common.Address) bool {
	if w.accountLifecycleChanges == nil {
		return false
	}
	lifecycle, exists := w.accountLifecycleChanges[addr]
	return exists && (lifecycle == lifecycleCreated || lifecycle == lifecycleCreatedAndDestructed)
}

func (w *TxWriteSet) Set(key StateObjectKey, value StateObjectValue) {
	if w.writes == nil {
		w.writes = make(map[StateObjectKey]StateObjectValue)
	}
	w.writes[key] = value
}

func (w *TxWriteSet) Delete(key StateObjectKey) {
	if w == nil || w.writes == nil {
		return
	}
	delete(w.writes, key)
}

func (w *TxWriteSet) Get(key StateObjectKey) (StateObjectValue, bool) {
	value, ok := w.writes[key]
	return value, ok
}

func (w *TxWriteSet) Entries() map[StateObjectKey]StateObjectValue {
	out := make(map[StateObjectKey]StateObjectValue, len(w.writes))
	for key, value := range w.writes {
		out[key] = value
	}
	return out
}

// Range iterates over write entries without copying the map.
func (w *TxWriteSet) Range(fn func(key StateObjectKey, value StateObjectValue)) {
	for k, v := range w.writes {
		fn(k, v)
	}
}

func (w *TxWriteSet) Clone() *TxWriteSet {
	if w == nil {
		return NewTxWriteSet()
	}
	out := NewTxWriteSet()
	for addr, lifecycle := range w.accountLifecycleChanges {
		out.accountLifecycleChanges[addr] = lifecycle
	}
	for key, value := range w.writes {
		out.writes[key] = cloneStateObjectValue(value)
	}
	return out
}

type TxReadSet struct {
	accountExistsVersion map[common.Address]VersionedExistence
	objectVersions       map[StateObjectKey]*VersionedValue
}

func NewTxReadSet() *TxReadSet {
	return &TxReadSet{
		accountExistsVersion: make(map[common.Address]VersionedExistence),
		objectVersions:       make(map[StateObjectKey]*VersionedValue),
	}
}

func (r *TxReadSet) RecordAccountExistence(addr common.Address, exists bool, version ObjectVersion) {
	r.accountExistsVersion[addr] = VersionedExistence{
		Exists:  exists,
		Version: version,
	}
}

func (r *TxReadSet) GetCachedAccountExistence(addr common.Address) (bool, bool) {
	if existence, ok := r.accountExistsVersion[addr]; ok {
		return existence.Exists, true
	}
	return false, false
}

// Insert the version for the given key and return the previous version if it exists and is different from the new version.
func (r *TxReadSet) RecordObjectVersion(key StateObjectKey, vv *VersionedValue) {
	r.objectVersions[key] = vv
}

func (r *TxReadSet) GetCachedObjectVersion(key StateObjectKey) (*StateObjectValue, bool) {
	if vv, ok := r.objectVersions[key]; ok {
		return &vv.Value, true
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
