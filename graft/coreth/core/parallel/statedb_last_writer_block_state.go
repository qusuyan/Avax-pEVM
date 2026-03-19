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

type ExistsState struct {
	Exists  bool
	Version ObjectVersion
}

type txLogs struct {
	entries []*types.Log
}

type txPreimages struct {
	entries map[common.Hash][]byte
}

type storageCacheKey struct {
	address common.Address
	slot    common.Hash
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

	// Canonical last-writer-wins entries carry both value and version together.
	objectStates sync.Map // map[StateObjectKey]*atomic.Pointer[VersionedValue]
	existsStates sync.Map // map[common.Address]*atomic.Pointer[ExistsState]
	// writtenAccounts tracks addresses that survive into the canonical writeback set.
	writtenAccounts sync.Map // map[common.Address]struct{}
	// Account and storage caches are used to avoid redundant loads from StateDB for commonly accessed accounts
	accountCache        sync.Map // map[common.Address]*atomic.Pointer[state.ParallelAccountCache]
	accountStorageCache sync.Map // map[common.Address]*sync.Map(slot -> *atomic.Pointer[common.Hash])

	readers []*state.ParallelReader

	// Side-effect tracking by tx index.
	logsByTx      []atomic.Pointer[txLogs]
	preimagesByTx []atomic.Pointer[txPreimages]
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

func (b *StateDBLastWriterBlockState) loadExistsState(addr common.Address) *ExistsState {
	value, ok := b.existsStates.Load(addr)
	if !ok {
		return nil
	}
	ptr := value.(*atomic.Pointer[ExistsState])
	exists := ptr.Load()
	if exists == nil {
		return nil
	}
	return exists
}

func (b *StateDBLastWriterBlockState) loadObjectState(key StateObjectKey) *VersionedValue {
	value, ok := b.objectStates.Load(key)
	if !ok {
		return nil
	}
	ptr := value.(*atomic.Pointer[VersionedValue])
	object := ptr.Load()
	if object == nil {
		return nil
	}
	return object
}

func (b *StateDBLastWriterBlockState) storeMergedBalanceLWW(key StateObjectKey, version ObjectVersion, incoming StateObjectValue) bool {
	incomingWrite, ok := incoming.BalanceWrite()
	if !ok {
		return b.storeObjectLWW(key, VersionedValue{Value: incoming, Version: version})
	}
	// Callers must commit in canonical tx order. This merge assumes later versions
	// should dominate earlier ones when deciding whether an incoming write is stale.
	ptr := b.getOrCreateObjectPtr(key)
	for {
		curr := ptr.Load()
		if curr != nil && curr.Version > version {
			return false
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
			return true
		}
	}
}

func (b *StateDBLastWriterBlockState) loadAccountCache(addr common.Address) (*state.ParallelAccountCache, bool) {
	value, ok := b.accountCache.Load(addr)
	if !ok {
		return nil, false
	}
	ptr := value.(*atomic.Pointer[state.ParallelAccountCache])
	return ptr.Load(), true
}

func (b *StateDBLastWriterBlockState) loadStorageCache(addr common.Address, slot common.Hash) *common.Hash {
	storage := b.getOrCreateAccountStorageCache(addr)
	value, ok := storage.Load(slot)
	if !ok {
		return nil
	}
	ptr := value.(*atomic.Pointer[common.Hash])
	return ptr.Load()
}

func (b *StateDBLastWriterBlockState) getOrCreateExistsPtr(addr common.Address) *atomic.Pointer[ExistsState] {
	ptr, _ := b.existsStates.LoadOrStore(addr, &atomic.Pointer[ExistsState]{})
	return ptr.(*atomic.Pointer[ExistsState])
}

func (b *StateDBLastWriterBlockState) getOrCreateAccountPtr(addr common.Address) *atomic.Pointer[state.ParallelAccountCache] {
	ptr, _ := b.accountCache.LoadOrStore(addr, &atomic.Pointer[state.ParallelAccountCache]{})
	return ptr.(*atomic.Pointer[state.ParallelAccountCache])
}

func (b *StateDBLastWriterBlockState) getOrCreateObjectPtr(key StateObjectKey) *atomic.Pointer[VersionedValue] {
	ptr, _ := b.objectStates.LoadOrStore(key, &atomic.Pointer[VersionedValue]{})
	return ptr.(*atomic.Pointer[VersionedValue])
}

func (b *StateDBLastWriterBlockState) getOrCreateAccountStorageCache(addr common.Address) *sync.Map {
	cache, _ := b.accountStorageCache.LoadOrStore(addr, &sync.Map{})
	return cache.(*sync.Map)
}

func (b *StateDBLastWriterBlockState) getOrCreateStoragePtr(addr common.Address, slot common.Hash) *atomic.Pointer[common.Hash] {
	storage := b.getOrCreateAccountStorageCache(addr)
	ptr, _ := storage.LoadOrStore(slot, &atomic.Pointer[common.Hash]{})
	storagePtr := ptr.(*atomic.Pointer[common.Hash])
	storage.LoadOrStore(slot, storagePtr)
	return storagePtr
}

func (b *StateDBLastWriterBlockState) markWrittenAccount(addr common.Address) {
	b.writtenAccounts.Store(addr, struct{}{})
}

func (b *StateDBLastWriterBlockState) buildPreloadAccountCache(addr common.Address) *state.ParallelAccountCache {
	cache, ok := b.loadAccountCache(addr)
	if !ok || cache == nil || cache.Data == nil {
		return nil
	}
	preload := &state.ParallelAccountCache{
		Address: cache.Address,
		Data:    cache.Data,
		Code:    cache.Code,
	}
	if value, ok := b.accountStorageCache.Load(addr); ok {
		value.(*sync.Map).Range(func(k, v any) bool {
			slot := k.(common.Hash)
			ptr := v.(*atomic.Pointer[common.Hash])
			storageValue := ptr.Load()
			if storageValue == nil {
				return true
			}
			if preload.Storage == nil {
				preload.Storage = make(map[common.Hash]common.Hash)
			}
			preload.Storage[slot] = *storageValue
			return true
		})
	}
	return preload
}

func (b *StateDBLastWriterBlockState) preloadWrittenAccounts() error {
	var load_err error
	b.writtenAccounts.Range(func(k, _ any) bool {
		addr := k.(common.Address)
		if cache := b.buildPreloadAccountCache(addr); cache != nil {
			if err := b.statedb.PreloadParallelAccount(cache); err != nil {
				load_err = err
				return false
			}
		}
		return true
	})
	return load_err
}

func (b *StateDBLastWriterBlockState) storeExistsLWW(addr common.Address, next ExistsState) bool {
	ptr := b.getOrCreateExistsPtr(addr)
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

func (b *StateDBLastWriterBlockState) storeObjectLWW(key StateObjectKey, next VersionedValue) bool {
	ptr := b.getOrCreateObjectPtr(key)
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

func (b *StateDBLastWriterBlockState) clearAddressObjectsUpToVersion(addr common.Address, version ObjectVersion, keepBalance bool) {
	b.objectStates.Range(func(k, v any) bool {
		key := k.(StateObjectKey)
		if key.Address != addr {
			return true
		}
		if keepBalance && key.Kind == StateObjectBalance {
			return true
		}
		ptr := v.(*atomic.Pointer[VersionedValue])
		for {
			curr := ptr.Load()
			if curr == nil || curr.Version > version {
				return true
			}
			if ptr.CompareAndSwap(curr, nil) {
				return true
			}
		}
	})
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

func (b *StateDBLastWriterBlockState) getOrLoadAccountCache(addr common.Address, workerID int) (*state.ParallelAccountCache, error) {
	if cache, ok := b.loadAccountCache(addr); ok {
		return cache, nil
	}
	reader, err := b.stateReaderForWorker(workerID)
	if err != nil {
		return nil, err
	}
	cache, err := reader.GetAccount(addr)
	if err != nil {
		return nil, err
	}
	b.getOrCreateAccountPtr(addr).CompareAndSwap(nil, cache)
	return cache, nil
}

func (b *StateDBLastWriterBlockState) getOrLoadStorage(addr common.Address, slot common.Hash, workerID int) (common.Hash, error) {
	if cache := b.loadStorageCache(addr, slot); cache != nil {
		return *cache, nil
	}
	account, err := b.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return common.Hash{}, err
	}
	if account == nil || account.Data == nil {
		return common.Hash{}, nil
	}
	reader, err := b.stateReaderForWorker(workerID)
	if err != nil {
		return common.Hash{}, err
	}
	value, err := reader.GetState(addr, account.Data.Root, slot)
	if err != nil {
		return common.Hash{}, err
	}
	valueCopy := value
	b.getOrCreateStoragePtr(addr, slot).CompareAndSwap(nil, &valueCopy)
	return value, nil
}

func (b *StateDBLastWriterBlockState) Exists(addr common.Address, workerID int) (bool, ObjectVersion, error) {
	if entry := b.loadExistsState(addr); entry != nil {
		return entry.Exists, entry.Version, nil
	}
	cache, err := b.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return false, ERROR_VERSION, err
	}
	return cache != nil, COMMITTED_VERSION, nil
}

func (b *StateDBLastWriterBlockState) Read(key StateObjectKey, workerID int) (*VersionedValue, error) {
	exists, version, err := b.Exists(key.Address, workerID)
	if err != nil {
		return nil, fmt.Errorf("failed to check existence for address %s: %w", key.Address.Hex(), err)
	}
	if !exists {
		return &VersionedValue{Value: StateObjectValue{}, Version: version}, nil
	}

	// If a previous txn has written to this state, return that value
	// Note that if value is written and the account is later created again, the stale write would have been
	// removed during ApplyWriteSet for the creation lifecycle. If there is an entry here we know it happens
	// after the account creation.
	if entry := b.loadObjectState(key); entry != nil {
		if balanceWrite, ok := entry.Value.BalanceWrite(); key.Kind == StateObjectBalance && ok {
			// We got a balanceWrite entry, need to resolve it before returning.
			cache, err := b.getOrLoadAccountCache(key.Address, workerID)
			if err != nil {
				return nil, err
			}
			baseBalance := new(uint256.Int)
			if cache != nil && cache.Data != nil && cache.Data.Balance != nil {
				baseBalance = cloneU256(cache.Data.Balance)
			}
			resolved := resolveBalanceWrite(baseBalance, balanceWrite)
			resolvedEntry := &VersionedValue{
				Value:   NewBalanceSetValue(resolved),
				Version: entry.Version,
			}
			ptr := b.getOrCreateObjectPtr(key)
			ptr.CompareAndSwap(entry, resolvedEntry)
			return resolvedEntry, nil
		} else {
			return entry, nil
		}
	}

	// Accounts created in this block start a fresh non-balance object epoch even
	// if the committed baseline had prior nonce/code/storage.
	if version != COMMITTED_VERSION && key.Kind != StateObjectBalance {
		return &VersionedValue{Value: zeroStateObjectValue(key.Kind), Version: version}, nil
	}

	// Reading from StateDB. We first check if it is already in cache.
	cache, err := b.getOrLoadAccountCache(key.Address, workerID)
	if err != nil {
		return nil, err
	}
	if cache == nil || cache.Data == nil {
		return &VersionedValue{Value: zeroStateObjectValue(key.Kind), Version: COMMITTED_VERSION}, nil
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
		value, err := b.getOrLoadStorage(key.Address, key.Slot, workerID)
		if err != nil {
			return nil, err
		}
		return &VersionedValue{Value: NewStorageValue(value), Version: COMMITTED_VERSION}, nil
	case StateObjectExtra:
		return &VersionedValue{Value: NewExtraValue(cache.Data.Extra), Version: COMMITTED_VERSION}, nil
	default:
		return nil, fmt.Errorf("unknown state object kind: %d", key.Kind)
	}
}

func zeroStateObjectValue(kind StateObjectKind) StateObjectValue {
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

	// Resolve existence/lifecycle first.
	for addr, lifecycle := range ws.accountLifecycleChanges {
		b.markWrittenAccount(addr)
		switch lifecycle {
		case lifecycleCreated:
			if !b.storeExistsLWW(addr, ExistsState{Exists: true, Version: version}) {
				// A newer version already exists; skip stale lifecycle.
				continue
			}
			// Creation starts a fresh object epoch for the account.
			// Keep balance to match TxWriteSet.CreateAccount semantics.
			b.clearAddressObjectsUpToVersion(addr, version, true)
		case lifecycleDestructed, lifecycleCreatedAndDestructed: // when a txn completes, destructed accounts no longer exist.
			if !b.storeExistsLWW(addr, ExistsState{Exists: false, Version: version}) {
				// A newer version already exists; skip stale lifecycle.
				continue
			}
		}
	}

	// Resolve object writes next.
	ws.Range(func(key StateObjectKey, write StateObjectValue) {
		// If this account is destructed at same or newer version, ignore
		// non-balance writes from this merge.
		if exists := b.loadExistsState(key.Address); exists != nil && !exists.Exists && exists.Version >= version {
			if key.Kind != StateObjectBalance {
				return
			}
		}
		b.markWrittenAccount(key.Address)
		if key.Kind == StateObjectBalance {
			b.storeMergedBalanceLWW(key, version, write)
		} else {
			b.storeObjectLWW(key, VersionedValue{Value: write, Version: version})
		}
	})

	return nil
}

func (b *StateDBLastWriterBlockState) AddLogs(txIndex int, logs []*types.Log) error {
	if txIndex < 0 || txIndex >= len(b.logsByTx) {
		return fmt.Errorf("tx index %d out of range for logs", txIndex)
	}
	b.logsByTx[txIndex].Store(&txLogs{entries: logs})
	return nil
}

func (b *StateDBLastWriterBlockState) AddPreimages(txIndex int, preimages map[common.Hash][]byte) error {
	if txIndex < 0 || txIndex >= len(b.preimagesByTx) {
		return fmt.Errorf("tx index %d out of range for preimages", txIndex)
	}
	b.preimagesByTx[txIndex].Store(&txPreimages{entries: preimages})
	return nil
}

func (b *StateDBLastWriterBlockState) ValidateReadSet(rs *TxReadSet, workerID int) bool {
	if rs == nil {
		return true
	}

	for addr, observedVersion := range rs.accountExistsVersion {
		currentVersion := COMMITTED_VERSION
		if entry := b.loadExistsState(addr); entry != nil {
			currentVersion = entry.Version
		}
		if currentVersion != observedVersion.Version {
			return false
		}
	}

	for key, observedVersion := range rs.objectVersions {
		currentVersion := COMMITTED_VERSION
		if entry := b.loadObjectState(key); entry != nil {
			currentVersion = entry.Version
		}
		if currentVersion != observedVersion.Version {
			return false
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

	// Apply existence lifecycle state first.
	b.existsStates.Range(func(k, v any) bool {
		addr := k.(common.Address)
		ptr := v.(*atomic.Pointer[ExistsState])
		value := ptr.Load()
		if value == nil {
			return true
		}
		if value.Exists {
			b.statedb.CreateAccount(addr)
		} else {
			b.statedb.SelfDestruct(addr)
		}
		return true
	})

	// Apply object last-writer-wins state.
	b.objectStates.Range(func(k, v any) bool {
		key := k.(StateObjectKey)
		ptr := v.(*atomic.Pointer[VersionedValue])
		objectState := ptr.Load()
		if objectState == nil {
			return true
		}
		switch key.Kind {
		case StateObjectBalance:
			if exists := b.loadExistsState(key.Address); exists != nil && !exists.Exists {
				// Account is destructed in this block - skip its balance
				return true
			}
			if balanceWrite, ok := objectState.Value.BalanceWrite(); ok {
				switch balanceWrite.Kind {
				case BalanceWriteSet:
					b.statedb.SetBalance(key.Address, &balanceWrite.Set)
				case BalanceWriteDelta:
					if balanceWrite.Delta.Negative {
						b.statedb.SubBalance(key.Address, &balanceWrite.Delta.Amount)
					} else {
						b.statedb.AddBalance(key.Address, &balanceWrite.Delta.Amount)
					}
				}
			}
		case StateObjectNonce:
			if nonce, ok := objectState.Value.Nonce(); ok {
				b.statedb.SetNonce(key.Address, nonce)
			}
		case StateObjectCode:
			if code, ok := objectState.Value.Code(); ok {
				b.statedb.SetCode(key.Address, code)
			}
		case StateObjectStorage:
			if storageValue, ok := objectState.Value.Storage(); ok {
				b.statedb.SetState(key.Address, key.Slot, storageValue, stateconf.SkipStateKeyTransformation())
			}
		case StateObjectExtra:
			if extra, ok := objectState.Value.Extra(); ok {
				b.statedb.SetExtra(key.Address, extra)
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
		}
	}

	for i := range b.preimagesByTx {
		preimages := b.preimagesByTx[i].Load()
		if preimages != nil {
			for hash, image := range preimages.entries {
				b.statedb.AddPreimage(hash, image)
			}
		}
	}

	b.statedb.SetError(b.dbErr)
	b.statedb.Finalise(deleteEmptyObjects)
	return nil
}

func (b *StateDBLastWriterBlockState) Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error) {
	if err := b.WriteBack(deleteEmptyObjects); err != nil {
		return common.Hash{}, fmt.Errorf("failed to write back block state: %w", err)
	}
	return b.statedb.Commit(block, deleteEmptyObjects, opts...)
}

var _ BlockState = (*StateDBLastWriterBlockState)(nil)
