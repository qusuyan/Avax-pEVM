package parallel

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/holiman/uint256"
)

type accountObjectStates struct {
	lifecycle atomic.Pointer[VersionedExistence]
	balance   atomic.Pointer[VersionedValue]
	nonce     atomic.Pointer[VersionedValue]
	codeHash  atomic.Pointer[VersionedValue]
	code      atomic.Pointer[VersionedValue]
	extra     atomic.Pointer[VersionedValue]
	storage   sync.Map // map[common.Hash]*atomic.Pointer[VersionedValue]
}

func (s *accountObjectStates) loadExists() *VersionedExistence {
	return s.lifecycle.Load()
}

func (s *accountObjectStates) loadObject(key AccountFieldKey) *VersionedValue {
	switch key.Kind {
	case StateObjectBalance:
		return s.balance.Load()
	case StateObjectNonce:
		return s.nonce.Load()
	case StateObjectCodeHash:
		return s.codeHash.Load()
	case StateObjectCode:
		return s.code.Load()
	case StateObjectExtra:
		return s.extra.Load()
	case StateObjectStorage:
		ptr, exists := s.storage.Load(key.Slot)
		if !exists || ptr == nil {
			return nil
		}
		return ptr.(*atomic.Pointer[VersionedValue]).Load()
	default:
		return nil
	}
}

func (s *accountObjectStates) clearObjectsUpToVersion(version ObjectVersion, keepBalance bool) {
	if !keepBalance {
		clearValuePtrUpToVersion(&s.balance, version)
	}
	clearValuePtrUpToVersion(&s.nonce, version)
	clearValuePtrUpToVersion(&s.codeHash, version)
	clearValuePtrUpToVersion(&s.code, version)
	clearValuePtrUpToVersion(&s.extra, version)
	s.storage.Range(func(_, v any) bool {
		clearValuePtrUpToVersion(v.(*atomic.Pointer[VersionedValue]), version)
		return true
	})
}

func clearValuePtrUpToVersion(ptr *atomic.Pointer[VersionedValue], version ObjectVersion) {
	for {
		curr := ptr.Load()
		if curr == nil || curr.Version > version {
			return
		}
		if ptr.CompareAndSwap(curr, nil) {
			return
		}
	}
}

// StateDBLastWriterBlockState keeps canonical in-block changes in a
// last-writer-wins map and uses StateDB as baseline + final sink.
//
// Reads check the last-writer-wins map first, then fall back to StateDB.
// ApplyWriteSet merges tx writes with last-writer-wins semantics.
// Commit materializes the last-writer-wins map into StateDB, then delegates to StateDB.Commit.
type StateDBLastWriterBlockState struct {
	statedb  *state.StateDB
	txHashes []common.Hash

	mu sync.RWMutex

	// Canonical last-writer-wins entries are grouped by account so lifecycle and
	// objects share one container and account recreation can reset state locally.
	objectStates sync.Map // map[common.Address]*accountObjectStates
	baseline     *stateReaderCache

	// Side-effect tracking by tx index.
	logsByTx      []atomic.Pointer[txLogs]
	preimagesByTx []atomic.Pointer[txPreimages]

	gasMeter stateAccessGasMeter
}

func NewStateDBLastWriterBlockState(statedb *state.StateDB, txHashes []common.Hash, workerCount int, pricer StateAccessGasPricer) *StateDBLastWriterBlockState {
	numTx := len(txHashes)
	return &StateDBLastWriterBlockState{
		statedb:       statedb,
		txHashes:      txHashes,
		baseline:      newStateReaderCache(statedb, workerCount),
		logsByTx:      make([]atomic.Pointer[txLogs], numTx),
		preimagesByTx: make([]atomic.Pointer[txPreimages], numTx),
		gasMeter:      stateAccessGasMeter{pricer: pricer},
	}
}

func (b *StateDBLastWriterBlockState) BindWorkerGasMeter(meter WorkerGasMeter) {
	b.gasMeter.meter = meter
}

// ============================ Functions for Write Set Management ============================

func (b *StateDBLastWriterBlockState) loadExistsState(addr common.Address) *VersionedExistence {
	if value, ok := b.objectStates.Load(addr); ok {
		accountObjectStates := value.(*accountObjectStates)
		return accountObjectStates.loadExists()
	}
	return nil
}

func (b *StateDBLastWriterBlockState) loadObjectState(addr common.Address, key AccountFieldKey) *VersionedValue {
	if value, ok := b.objectStates.Load(addr); ok {
		accountObjectStates := value.(*accountObjectStates)
		if vv := accountObjectStates.loadObject(key); vv != nil {
			return vv
		}
		if exists := accountObjectStates.loadExists(); exists != nil && exists.Exists && key.Kind != StateObjectBalance {
			// If the account exists and the key is not balance, return the default value for that key.
			return &VersionedValue{Value: INITIAL_STATE_OBJECT_VALUE, Version: exists.Version}
		}
	}
	return nil
}

func (b *StateDBLastWriterBlockState) getOrCreateAccountObjects(addr common.Address) *accountObjectStates {
	if value, ok := b.objectStates.Load(addr); ok {
		return value.(*accountObjectStates)
	}
	created := &accountObjectStates{}
	value, _ := b.objectStates.LoadOrStore(addr, created)
	return value.(*accountObjectStates)
}

func (b *StateDBLastWriterBlockState) getOrCreateObjectPtr(addr common.Address, key AccountFieldKey) *atomic.Pointer[VersionedValue] {
	accountPtr := b.getOrCreateAccountObjects(addr)
	switch key.Kind {
	case StateObjectBalance:
		return &accountPtr.balance
	case StateObjectNonce:
		return &accountPtr.nonce
	case StateObjectCodeHash:
		return &accountPtr.codeHash
	case StateObjectCode:
		return &accountPtr.code
	case StateObjectExtra:
		return &accountPtr.extra
	case StateObjectStorage:
		if ptr, ok := accountPtr.storage.Load(key.Slot); ok {
			return ptr.(*atomic.Pointer[VersionedValue])
		}
		created := &atomic.Pointer[VersionedValue]{}
		ptr, _ := accountPtr.storage.LoadOrStore(key.Slot, created)
		return ptr.(*atomic.Pointer[VersionedValue])
	default:
		panic(fmt.Sprintf("unknown state object kind: %d", key.Kind))
	}
}

func (b *StateDBLastWriterBlockState) storeExistsLWW(addr common.Address, next VersionedExistence) bool {
	ptr := &b.getOrCreateAccountObjects(addr).lifecycle
	for {
		curr := ptr.Load()
		if curr != nil && curr.Version > next.Version {
			return false
		}
		if ptr.CompareAndSwap(curr, &next) {
			return true
		}
	}
}

func (b *StateDBLastWriterBlockState) storeObjectLWW(addr common.Address, key AccountFieldKey, next VersionedValue) bool {
	ptr := b.getOrCreateObjectPtr(addr, key)
	for {
		curr := ptr.Load()
		if curr != nil && curr.Version > next.Version {
			return false
		}
		if ptr.CompareAndSwap(curr, &next) {
			return true
		}
	}
}

func (b *StateDBLastWriterBlockState) storeMergedBalanceLWW(addr common.Address, key AccountFieldKey, version ObjectVersion, incoming StateObjectValue) (bool, error) {
	incomingWrite, ok := incoming.BalanceWrite()
	if !ok {
		return false, fmt.Errorf("invalid balance write value for address %v: %v", addr, incoming)
	}
	// Callers must commit in canonical tx order. This merge assumes later versions
	// should dominate earlier ones when deciding whether an incoming write is stale.
	ptr := b.getOrCreateObjectPtr(addr, key)
	for {
		curr := ptr.Load()
		if curr != nil && curr.Version > version {
			return false, fmt.Errorf("stale balance write currently not supported: address %v, incoming version %d, current version %d", addr, version, curr.Version)
		}
		var next *VersionedValue
		if curr != nil {
			currWrite, ok := curr.Value.BalanceWrite()
			if ok {
				merged, keep := mergeBalanceWrites(currWrite, incomingWrite)
				if !keep {
					next = nil
				} else {
					next = &VersionedValue{
						Value:   StateObjectValue{balance: merged},
						Version: version,
					}
				}
			} else {
				next = &VersionedValue{Value: incoming, Version: version}
			}
		} else {
			next = &VersionedValue{Value: incoming, Version: version}
		}
		if ptr.CompareAndSwap(curr, next) {
			return true, nil
		}
	}
}

func (b *StateDBLastWriterBlockState) clearAddressObjectsUpToVersion(addr common.Address, version ObjectVersion, keepBalance bool) {
	value, ok := b.objectStates.Load(addr)
	if ok {
		value.(*accountObjectStates).clearObjectsUpToVersion(version, keepBalance)
	}
}

// ========================== Functions for Cache Preload Helpers ============================

func (b *StateDBLastWriterBlockState) preloadWrittenAccounts() error {
	var load_err error
	b.objectStates.Range(func(addrRaw, writesRaw any) bool {
		addr := addrRaw.(common.Address)
		writes := writesRaw.(*accountObjectStates)
		cache, ok := b.baseline.loadAccountCache(addr)
		if !ok || cache == nil || cache.Data == nil {
			return true // continue to the next account if cache is not present
		}
		writes.storage.Range(func(keyRaw, _ any) bool {
			slotKey := keyRaw.(common.Hash)
			storageCache, ok := b.baseline.loadStorageCache(addr, slotKey)
			if !ok || storageCache == nil {
				// continue to the next slot if the storage slot is not in cache
				return true
			}
			if cache.Storage == nil {
				cache.Storage = make(map[common.Hash]common.Hash)
			}
			cache.Storage[slotKey] = *storageCache
			return true
		})
		if err := b.statedb.PreloadParallelAccount(cache); err != nil {
			load_err = err
			return false
		}
		return true
	})
	return load_err
}

// ========================== BlockState interface ============================

func (b *StateDBLastWriterBlockState) Exists(addr common.Address, workerID int, _ ObjectVersion) (*VersionedExistence, error) {
	if entry := b.loadExistsState(addr); entry != nil {
		return entry, nil
	}
	cache, err := b.baseline.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return nil, err
	}
	return &VersionedExistence{
		Exists:  cache != nil,
		Version: COMMITTED_VERSION,
	}, nil
}

func (b *StateDBLastWriterBlockState) Read(addr common.Address, key AccountFieldKey, workerID int, _ ObjectVersion) (*VersionedValue, error) {
	// If a previous txn has written to this state, return that value
	// Note that if value is written and the account is later created again, the stale write would have been
	// removed during ApplyWriteSet for the creation lifecycle. If there is an entry here we know it happens
	// after the account creation.
	if entry := b.loadObjectState(addr, key); entry != nil {
		if key.Kind == StateObjectBalance {
			if balanceWrite, ok := entry.Value.BalanceWrite(); ok {
				if balanceWrite.Kind == BalanceWriteDelta {
					// We got a balanceWrite entry, need to resolve it before returning.
					cache, err := b.baseline.getOrLoadAccountCache(addr, workerID)
					if err != nil {
						return nil, err
					}
					var baseBalance *uint256.Int
					if cache != nil && cache.Data != nil && cache.Data.Balance != nil {
						baseBalance = cache.Data.Balance
					}
					resolved := resolveBalanceWrite(baseBalance, balanceWrite)
					resolvedEntry := &VersionedValue{
						Value:   NewBalanceSetValue(resolved),
						Version: entry.Version,
					}
					ptr := b.getOrCreateObjectPtr(addr, key)
					ptr.CompareAndSwap(entry, resolvedEntry)
					return resolvedEntry, nil
				}
			}
		}
		return entry, nil
	}

	// Reading from StateDB - this will first check if the account is in cache.
	cache, err := b.baseline.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return nil, fmt.Errorf("failed to check existence for address %v: %w", addr, err)
	}
	if cache == nil || cache.Data == nil {
		// The account does not exist at all -> return zero.
		return &VersionedValue{Value: StateObjectValue{}, Version: COMMITTED_VERSION}, nil
	}

	switch key.Kind {
	case StateObjectBalance:
		return &VersionedValue{Value: NewBalanceSetValue(cache.Data.Balance), Version: COMMITTED_VERSION}, nil
	case StateObjectNonce:
		return &VersionedValue{Value: NewNonceValue(cache.Data.Nonce), Version: COMMITTED_VERSION}, nil
	case StateObjectCodeHash:
		return &VersionedValue{Value: NewCodeHashValue(common.BytesToHash(cache.Data.CodeHash)), Version: COMMITTED_VERSION}, nil
	case StateObjectCode:
		return &VersionedValue{Value: NewCodeValue(cache.Code), Version: COMMITTED_VERSION}, nil
	case StateObjectStorage:
		// The current implementation of GetState involves an extra read for account data, but in almost all workloads account would be read before state so it would be a cache hit.
		value, err := b.baseline.getOrLoadStorage(addr, key.Slot, workerID)
		if err != nil {
			return nil, err
		}
		checkedValue := common.Hash{}
		if value != nil {
			checkedValue = *value // return the actual value if the storage slot exists
		}
		return &VersionedValue{Value: NewStorageValue(checkedValue), Version: COMMITTED_VERSION}, nil
	case StateObjectExtra:
		return &VersionedValue{Value: NewExtraValue(cache.Data.Extra), Version: COMMITTED_VERSION}, nil
	default:
		return nil, fmt.Errorf("unknown state object kind: %d", key.Kind)
	}
}

func (b *StateDBLastWriterBlockState) Logs() []*types.Log {
	total := 0
	for i := range b.logsByTx {
		logs := b.logsByTx[i].Load()
		if logs != nil {
			total += len(logs.entries)
		}
	}
	out := make([]*types.Log, 0, total)
	for i := range b.logsByTx {
		logs := b.logsByTx[i].Load()
		if logs == nil {
			continue
		}
		out = append(out, logs.entries...)
	}
	return out
}

func (b *StateDBLastWriterBlockState) ApplyWriteSet(_ int, version ObjectVersion, workerID int, ws *TxWriteSet) error {
	if ws == nil {
		return nil
	}

	addressesToPrefetch := make([][]byte, len(ws.accounts))

	ws.Range(func(addr common.Address, writes *AccountWriteSet) {
		addressesToPrefetch = append(addressesToPrefetch, addr[:])

		b.gasMeter.chargeCommitLifecycle(workerID, writes.lifecycle)
		switch writes.lifecycle {
		case lifecycleCreated:
			if !b.storeExistsLWW(addr, VersionedExistence{Exists: true, Version: version}) {
				// A newer version already exists; skip stale lifecycle.
				return
			}
			// Creation starts a fresh object epoch for the account.
			// Keep balance to match TxWriteSet.CreateAccount semantics.
			b.clearAddressObjectsUpToVersion(addr, version, true)
		case lifecycleDestructed, lifecycleCreatedAndDestructed: // when a txn completes, destructed accounts no longer exist.
			if !b.storeExistsLWW(addr, VersionedExistence{Exists: false, Version: version}) {
				// A newer version already exists; skip stale lifecycle.
				return
			}
		}

		if writes.balance != nil {
			b.storeMergedBalanceLWW(addr, BalanceKey(), version, *writes.balance)
		}

		if exists := b.loadExistsState(addr); exists != nil && !exists.Exists && exists.Version >= version {
			// skip non-balance writes if the account does not exist at this version
			return
		}

		if writes.code != nil {
			b.storeObjectLWW(addr, CodeKey(), VersionedValue{Value: *writes.code, Version: version})
		}

		if writes.codeHash != nil {
			b.storeObjectLWW(addr, CodeHashKey(), VersionedValue{Value: *writes.codeHash, Version: version})
		}

		if writes.nonce != nil {
			b.storeObjectLWW(addr, NonceKey(), VersionedValue{Value: *writes.nonce, Version: version})
		}

		for slot, storageWrite := range writes.storage {
			b.gasMeter.chargeCommitWrite(workerID, StorageKey(slot))
			b.storeObjectLWW(addr, StorageKey(slot), VersionedValue{Value: *storageWrite, Version: version})
		}

		if writes.extra != nil {
			b.storeObjectLWW(addr, ExtraKey(), VersionedValue{Value: *writes.extra, Version: version})
		}
	})

	b.statedb.Prefetch(addressesToPrefetch)

	return nil
}

func (b *StateDBLastWriterBlockState) AddLogs(txIndex int, workerID int, logs []*types.Log) error {
	if txIndex < 0 || txIndex >= len(b.logsByTx) {
		return fmt.Errorf("tx index %d out of range for logs", txIndex)
	}
	for _, log := range logs {
		b.gasMeter.chargeCommitLog(workerID, log)
	}
	wrapped := txLogsPool.Get().(*txLogs)
	wrapped.entries = logs
	b.logsByTx[txIndex].Store(wrapped)
	return nil
}

func (b *StateDBLastWriterBlockState) AddPreimages(txIndex int, workerID int, preimages map[common.Hash][]byte) error {
	if txIndex < 0 || txIndex >= len(b.preimagesByTx) {
		return fmt.Errorf("tx index %d out of range for preimages", txIndex)
	}
	for _, preimage := range preimages {
		b.gasMeter.chargeCommitPreimage(workerID, preimage)
	}
	wrapped := txPreimagesPool.Get().(*txPreimages)
	wrapped.entries = preimages
	b.preimagesByTx[txIndex].Store(wrapped)
	return nil
}

func (b *StateDBLastWriterBlockState) ValidateReadSet(rs *TxReadSet, _ ObjectVersion, workerID int) bool {
	if rs == nil {
		return true
	}

	for addr, readSet := range rs.accounts {
		if readSet.exists != nil {
			currentVersion := COMMITTED_VERSION
			if entry := b.loadExistsState(addr); entry != nil {
				currentVersion = entry.Version
			}
			if currentVersion != readSet.exists.Version {
				return false
			}
		}

		var validateKeyVersion = func(addr common.Address, key AccountFieldKey, version ObjectVersion) bool {
			currentVersion := COMMITTED_VERSION
			if entry := b.loadObjectState(addr, key); entry != nil {
				currentVersion = entry.Version
			}
			if currentVersion != version {
				return false
			}
			return true
		}

		if readSet.balance != nil {
			b.gasMeter.chargeValidationRead(workerID, BalanceKey())
			if !validateKeyVersion(addr, BalanceKey(), readSet.balance.Version) {
				return false
			}
		}

		if readSet.nonce != nil {
			b.gasMeter.chargeValidationRead(workerID, NonceKey())
			if !validateKeyVersion(addr, NonceKey(), readSet.nonce.Version) {
				return false
			}
		}

		if readSet.code != nil {
			b.gasMeter.chargeValidationRead(workerID, CodeKey())
			if !validateKeyVersion(addr, CodeKey(), readSet.code.Version) {
				return false
			}
		}

		if readSet.codeHash != nil {
			b.gasMeter.chargeValidationRead(workerID, CodeHashKey())
			if !validateKeyVersion(addr, CodeHashKey(), readSet.codeHash.Version) {
				return false
			}
		}

		for slot, storageRead := range readSet.storage {
			b.gasMeter.chargeValidationRead(workerID, StorageKey(slot))
			if *storageRead == nil {
				continue
			}
			if !validateKeyVersion(addr, StorageKey(slot), (*storageRead).Version) {
				return false
			}
		}

		if readSet.extra != nil {
			if !validateKeyVersion(addr, ExtraKey(), readSet.extra.Version) {
				return false
			}
		}
	}
	return true
}

// We can assume that when Commit is called, transactions have been fully applied and no more concurrent writes are happening, so we can safely materialize the last-writer-wins map into the underlying StateDB without additional synchronization.
func (b *StateDBLastWriterBlockState) WriteBack(deleteEmptyObjects bool) error {
	if b == nil || b.statedb == nil {
		return fmt.Errorf("nil base state")
	}
	if err := b.preloadWrittenAccounts(); err != nil {
		return fmt.Errorf("failed to preload canonical state: %w", err)
	}

	b.objectStates.Range(func(k, v any) bool {
		addr := k.(common.Address)
		accountStates := v.(*accountObjectStates)
		lifecycle := accountStates.lifecycle.Load()
		if lifecycle != nil {
			if lifecycle.Exists {
				b.statedb.CreateAccount(addr)
			} else {
				b.statedb.SelfDestruct(addr)
			}
		}

		if balanceValue := accountStates.balance.Load(); balanceValue != nil {
			if lifecycle == nil || lifecycle.Exists {
				if balanceWrite, ok := balanceValue.Value.BalanceWrite(); ok {
					switch balanceWrite.Kind {
					case BalanceWriteSet:
						b.statedb.SetBalance(addr, &balanceWrite.Set)
					case BalanceWriteDelta:
						if balanceWrite.Delta.Negative {
							b.statedb.SubBalance(addr, &balanceWrite.Delta.Amount)
						} else {
							b.statedb.AddBalance(addr, &balanceWrite.Delta.Amount)
						}
					}
				}
			}
		}

		if nonceValue := accountStates.nonce.Load(); nonceValue != nil {
			if nonce, ok := nonceValue.Value.Nonce(); ok {
				b.statedb.SetNonce(addr, nonce)
			}
		}

		if codeValue := accountStates.code.Load(); codeValue != nil {
			if code, ok := codeValue.Value.Code(); ok {
				b.statedb.SetCode(addr, code)
			}
		}

		accountStates.storage.Range(func(k, v any) bool {
			slot := k.(common.Hash)
			storageValue := v.(*atomic.Pointer[VersionedValue]).Load()
			if storageValue != nil {
				if storage, ok := storageValue.Value.Storage(); ok {
					b.statedb.SetState(addr, slot, storage)
				}
			}
			return true
		})

		if extraValue := accountStates.extra.Load(); extraValue != nil {
			if extra, ok := extraValue.Value.Extra(); ok {
				b.statedb.SetExtra(addr, extra)
			}
		}

		return true
	})

	// Apply logs and preimages in tx-index order.
	for i := range b.logsByTx {
		b.statedb.SetTxContext(b.txHashes[i], i)
		logs := b.logsByTx[i].Load()
		if logs != nil {
			for _, entry := range logs.entries {
				if entry != nil {
					b.statedb.AddLog(entry)
				}
			}
			logs.entries = nil
			txLogsPool.Put(logs)
			b.logsByTx[i].Store(nil)
		}
	}

	for i := range b.preimagesByTx {
		preimages := b.preimagesByTx[i].Load()
		if preimages != nil {
			for hash, image := range preimages.entries {
				b.statedb.AddPreimage(hash, image)
			}
			preimages.entries = nil
			txPreimagesPool.Put(preimages)
			b.preimagesByTx[i].Store(nil)
		}
	}

	b.baseline.accumulateDurations(b.statedb)
	b.statedb.FinaliseHelper(deleteEmptyObjects, false)
	return nil
}

func (b *StateDBLastWriterBlockState) Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error) {
	if err := b.WriteBack(deleteEmptyObjects); err != nil {
		return common.Hash{}, fmt.Errorf("failed to write back block state: %w", err)
	}
	return b.statedb.Commit(block, deleteEmptyObjects, opts...)
}

var _ BlockState = (*StateDBLastWriterBlockState)(nil)
