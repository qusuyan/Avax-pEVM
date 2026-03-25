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

type txLogs struct {
	entries []*types.Log
}

type txPreimages struct {
	entries map[common.Hash][]byte
}

type accountCacheEntry struct {
	ready chan struct{}
	value *state.ParallelAccountCache
	err   error
}

type storageCacheEntry struct {
	ready chan struct{}
	value *common.Hash
	err   error
}

var txLogsPool = sync.Pool{
	New: func() any {
		return new(txLogs)
	},
}

var txPreimagesPool = sync.Pool{
	New: func() any {
		return new(txPreimages)
	},
}

// StateDBLastWriterBlockState keeps canonical in-block changes in a
// last-writer-wins map and uses StateDB as baseline + final sink.
//
// Reads check the last-writer-wins map first, then fall back to StateDB.
// ApplyWriteSet merges tx writes with last-writer-wins semantics.
// Commit materializes the last-writer-wins map into StateDB, then delegates to StateDB.Commit.
type StateDBLastWriterBlockState struct {
	statedb *state.StateDB
	txHashs []common.Hash

	mu sync.RWMutex

	// Sticky shared error: first DB/state failure wins.
	dbErr error

	// Canonical last-writer-wins entries are grouped by account so lifecycle and
	// objects share one container and account recreation can reset state locally.
	objectStates sync.Map // map[common.Address]*accountObjectStates
	// Account and storage caches are used to avoid redundant loads from StateDB for commonly accessed accounts
	accountCache        sync.Map // map[common.Address]*accountCacheEntry
	accountStorageCache sync.Map // map[common.Address]*sync.Map(slot -> *storageCacheEntry)

	readers []*state.ParallelReader

	// Side-effect tracking by tx index.
	logsByTx      []atomic.Pointer[txLogs]
	preimagesByTx []atomic.Pointer[txPreimages]

	// for account prefetching
	addressesToPrefetch [][]byte
}

func NewStateDBLastWriterBlockState(statedb *state.StateDB, txHashs []common.Hash, workerCount int) *StateDBLastWriterBlockState {
	numTx := len(txHashs)
	if workerCount <= 0 {
		workerCount = 1
	}
	readers := make([]*state.ParallelReader, workerCount)
	readers[0] = state.NewParallelReader(statedb)
	for i := 1; i < len(readers); i++ {
		readers[i] = readers[0].Copy()
	}

	return &StateDBLastWriterBlockState{
		statedb:       statedb,
		txHashs:       txHashs,
		readers:       readers,
		logsByTx:      make([]atomic.Pointer[txLogs], numTx),
		preimagesByTx: make([]atomic.Pointer[txPreimages], numTx),
	}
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
				if keep {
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

// ============================ Functions for Cache Management ============================
func (b *StateDBLastWriterBlockState) loadAccountCache(addr common.Address) (*state.ParallelAccountCache, bool) {
	value, ok := b.accountCache.Load(addr)
	if !ok {
		return nil, false
	}
	entry := value.(*accountCacheEntry)
	<-entry.ready
	return entry.value, true
}

func (b *StateDBLastWriterBlockState) getOrCreateAccountCacheEntry(addr common.Address) (*accountCacheEntry, bool) {
	if entry, ok := b.accountCache.Load(addr); ok {
		return entry.(*accountCacheEntry), true
	}
	created := &accountCacheEntry{ready: make(chan struct{})}
	entry, loaded := b.accountCache.LoadOrStore(addr, created)
	return entry.(*accountCacheEntry), loaded
}

func (b *StateDBLastWriterBlockState) getOrCreateAccountStorageCache(addr common.Address) *sync.Map {
	if cache, ok := b.accountStorageCache.Load(addr); ok {
		return cache.(*sync.Map)
	}
	created := &sync.Map{}
	cache, _ := b.accountStorageCache.LoadOrStore(addr, created)
	return cache.(*sync.Map)
}

func (b *StateDBLastWriterBlockState) loadStorageCache(addr common.Address, slot common.Hash) (*common.Hash, bool) {
	cache, ok := b.accountStorageCache.Load(addr)
	if !ok {
		return nil, false
	}
	storage := cache.(*sync.Map)
	entry, ok := storage.Load(slot)
	if !ok {
		return nil, false
	}
	cacheEntry := entry.(*storageCacheEntry)
	<-cacheEntry.ready
	return cacheEntry.value, true
}

func (b *StateDBLastWriterBlockState) getOrCreateStorageEntry(addr common.Address, slot common.Hash) (*storageCacheEntry, bool) {
	storage := b.getOrCreateAccountStorageCache(addr)
	if entry, ok := storage.Load(slot); ok {
		return entry.(*storageCacheEntry), true
	}
	created := &storageCacheEntry{ready: make(chan struct{})}
	entry, loaded := storage.LoadOrStore(slot, created)
	return entry.(*storageCacheEntry), loaded
}

func (b *StateDBLastWriterBlockState) getOrLoadAccountCache(addr common.Address, workerID int) (*state.ParallelAccountCache, error) {
	reader, err := b.stateReaderForWorker(workerID)
	if err != nil {
		return nil, err
	}
	entry, loaded := b.getOrCreateAccountCacheEntry(addr)
	if loaded {
		<-entry.ready
		return entry.value, entry.err
	}
	cache, err := reader.GetAccount(addr)
	entry.value = cache
	entry.err = err
	close(entry.ready)
	return cache, err
}

func (b *StateDBLastWriterBlockState) getOrLoadStorage(addr common.Address, slot common.Hash, workerID int) (*common.Hash, error) {
	if value, ok := b.loadStorageCache(addr, slot); ok {
		return value, nil
	}
	reader, err := b.stateReaderForWorker(workerID)
	if err != nil {
		return nil, err
	}
	entry, loaded := b.getOrCreateStorageEntry(addr, slot)
	if loaded {
		<-entry.ready
		return entry.value, entry.err
	}
	account, err := b.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		entry.err = err
		close(entry.ready)
		return nil, err
	}
	if account == nil || account.Data == nil {
		close(entry.ready)
		return nil, nil
	}
	value, err := reader.GetState(addr, account.Data.Root, slot)
	if err != nil {
		entry.err = err
		close(entry.ready)
		return nil, err
	}
	entry.value = value
	close(entry.ready)
	return value, nil
}

// ========================== Functions for Cache Preload Helpers ============================

func (b *StateDBLastWriterBlockState) preloadWrittenAccounts() error {
	var load_err error
	b.objectStates.Range(func(addrRaw, writesRaw any) bool {
		addr := addrRaw.(common.Address)
		writes := writesRaw.(*accountObjectStates)
		cache, ok := b.loadAccountCache(addr)
		if !ok || cache == nil || cache.Data == nil {
			return true // continue to the next account if cache is not present
		}
		writes.storage.Range(func(keyRaw, _ any) bool {
			slotKey := keyRaw.(common.Hash)
			storageCache, ok := b.loadStorageCache(addr, slotKey)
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

func (b *StateDBLastWriterBlockState) setError(err error) {
	if err == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.dbErr == nil {
		b.dbErr = err
	}
}

func (b *StateDBLastWriterBlockState) Error() error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.dbErr
}

func (b *StateDBLastWriterBlockState) stateReaderForWorker(workerID int) (*state.ParallelReader, error) {
	if workerID < 0 || workerID >= len(b.readers) {
		return nil, fmt.Errorf("worker ID %d out of range [0,%d)", workerID, len(b.readers))
	}
	reader := b.readers[workerID]
	if reader == nil {
		return nil, fmt.Errorf("baseline reader for worker ID %d is not initialized", workerID)
	}
	return reader, nil
}

func (b *StateDBLastWriterBlockState) Exists(addr common.Address, workerID int) (*VersionedExistence, error) {
	if entry := b.loadExistsState(addr); entry != nil {
		return entry, nil
	}
	cache, err := b.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return nil, err
	}
	return &VersionedExistence{
		Exists:  cache != nil,
		Version: COMMITTED_VERSION,
	}, nil
}

func (b *StateDBLastWriterBlockState) Read(addr common.Address, key AccountFieldKey, workerID int) (*VersionedValue, error) {
	// If a previous txn has written to this state, return that value
	// Note that if value is written and the account is later created again, the stale write would have been
	// removed during ApplyWriteSet for the creation lifecycle. If there is an entry here we know it happens
	// after the account creation.
	if entry := b.loadObjectState(addr, key); entry != nil {
		if balanceWrite, ok := entry.Value.BalanceWrite(); key.Kind == StateObjectBalance && ok {
			// We got a balanceWrite entry, need to resolve it before returning.
			cache, err := b.getOrLoadAccountCache(addr, workerID)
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
		} else {
			return entry, nil
		}
	}

	// Reading from StateDB - this will first check if the account is in cache.
	cache, err := b.getOrLoadAccountCache(addr, workerID)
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
		value, err := b.getOrLoadStorage(addr, key.Slot, workerID)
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
		for _, entry := range logs.entries {
			if entry == nil {
				continue
			}
			out = append(out, entry)
		}
	}
	return out
}

func (b *StateDBLastWriterBlockState) ApplyWriteSet(_ int, version ObjectVersion, ws *TxWriteSet) error {
	if ws == nil {
		return nil
	}

	// if b.addressesToPrefetch == nil || cap(b.addressesToPrefetch) < len(ws.accounts) {
	// 	// reserve new space for address prefetching
	// 	b.addressesToPrefetch = make([][]byte, len(ws.accounts))
	// } else {
	// 	// just clear the original space
	// 	clear(b.addressesToPrefetch)
	// }

	ws.Range(func(addr common.Address, writes *AccountWriteSet) {
		// b.addressesToPrefetch = append(b.addressesToPrefetch, addr[:])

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
			b.storeObjectLWW(addr, StorageKey(slot), VersionedValue{Value: *storageWrite, Version: version})
		}

		if writes.extra != nil {
			b.storeObjectLWW(addr, ExtraKey(), VersionedValue{Value: *writes.extra, Version: version})
		}
	})

	// b.statedb.Prefetch(b.addressesToPrefetch)

	return nil
}

func (b *StateDBLastWriterBlockState) AddLogs(txIndex int, logs []*types.Log) error {
	if txIndex < 0 || txIndex >= len(b.logsByTx) {
		return fmt.Errorf("tx index %d out of range for logs", txIndex)
	}
	wrapped := txLogsPool.Get().(*txLogs)
	wrapped.entries = logs
	b.logsByTx[txIndex].Store(wrapped)
	return nil
}

func (b *StateDBLastWriterBlockState) AddPreimages(txIndex int, preimages map[common.Hash][]byte) error {
	if txIndex < 0 || txIndex >= len(b.preimagesByTx) {
		return fmt.Errorf("tx index %d out of range for preimages", txIndex)
	}
	wrapped := txPreimagesPool.Get().(*txPreimages)
	wrapped.entries = preimages
	b.preimagesByTx[txIndex].Store(wrapped)
	return nil
}

func (b *StateDBLastWriterBlockState) validateVersion(addr common.Address, key AccountFieldKey, version ObjectVersion) bool {
	currentVersion := COMMITTED_VERSION
	if entry := b.loadObjectState(addr, key); entry != nil {
		currentVersion = entry.Version
	}
	if currentVersion != version {
		return false
	}
	return true
}

func (b *StateDBLastWriterBlockState) ValidateReadSet(rs *TxReadSet, workerID int) bool {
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

		if readSet.balance != nil {
			if !b.validateVersion(addr, BalanceKey(), readSet.balance.Version) {
				return false
			}
		}

		if readSet.nonce != nil {
			if !b.validateVersion(addr, NonceKey(), readSet.nonce.Version) {
				return false
			}
		}

		if readSet.code != nil {
			if !b.validateVersion(addr, CodeKey(), readSet.code.Version) {
				return false
			}
		}

		if readSet.codeHash != nil {
			if !b.validateVersion(addr, CodeHashKey(), readSet.codeHash.Version) {
				return false
			}
		}

		for slot, storageRead := range readSet.storage {
			if !b.validateVersion(addr, StorageKey(slot), (*storageRead).Version) {
				return false
			}
		}

		if readSet.extra != nil {
			if !b.validateVersion(addr, ExtraKey(), readSet.extra.Version) {
				return false
			}
		}
	}
	return true
}

// We can assume that when Commit is called, transactions have been fully applied and no more concurrent writes are happening, so we can safely materialize the last-writer-wins map into the underlying StateDB without additional synchronization.
func (b *StateDBLastWriterBlockState) WriteBack(deleteEmptyObjects bool) error {
	if b.statedb == nil {
		return fmt.Errorf("nil base state")
	}
	if err := b.Error(); err != nil {
		return fmt.Errorf("commit aborted due to earlier error: %w", err)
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

		balanceValue := accountStates.balance.Load()
		if balanceValue != nil {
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

		nonceValue := accountStates.nonce.Load()
		if nonceValue != nil {
			if nonce, ok := nonceValue.Value.Nonce(); ok {
				b.statedb.SetNonce(addr, nonce)
			}
		}

		codeValue := accountStates.code.Load()
		if codeValue != nil {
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

		extraValue := accountStates.extra.Load()
		if extraValue != nil {
			if extra, ok := extraValue.Value.Extra(); ok {
				b.statedb.SetExtra(addr, extra)
			}
		}

		return true
	})

	// Apply logs and preimages in tx-index order.
	for i := range b.logsByTx {
		b.statedb.SetTxContext(b.txHashs[i], i)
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

	b.statedb.SetError(b.dbErr)
	b.statedb.FinaliseHelper(deleteEmptyObjects, true)
	return nil
}

func (b *StateDBLastWriterBlockState) Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error) {
	if err := b.WriteBack(deleteEmptyObjects); err != nil {
		return common.Hash{}, fmt.Errorf("failed to write back block state: %w", err)
	}
	return b.statedb.Commit(block, deleteEmptyObjects, opts...)
}

var _ BlockState = (*StateDBLastWriterBlockState)(nil)
