package parallel

import (
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/holiman/uint256"
)

type mvccAccountObjectStates struct {
	existence mvccExistenceHistory
	balance   mvccValueHistory
	nonce     mvccValueHistory
	codeHash  mvccValueHistory
	code      mvccValueHistory
	extra     mvccValueHistory
	storage   sync.Map // map[common.Hash]*mvccValueHistory
}

type mvccExistenceHistory struct {
	mu      sync.RWMutex
	entries []VersionedExistence
}

func (h *mvccExistenceHistory) append(next VersionedExistence) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n := len(h.entries); n > 0 && next.Version < h.entries[n-1].Version {
		return fmt.Errorf("mvcc existence history append out of order: latest=%d next=%d", h.entries[n-1].Version, next.Version)
	}
	h.entries = append(h.entries, next)
	return nil
}

func (h *mvccExistenceHistory) newestBefore(snapshotVersion ObjectVersion) *VersionedExistence {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.entries) == 0 {
		return nil
	}
	idx, _ := slices.BinarySearchFunc(h.entries, VersionedExistence{Version: snapshotVersion}, func(a, b VersionedExistence) int {
		switch {
		case a.Version < b.Version:
			return -1
		case a.Version > b.Version:
			return 1
		default:
			return 0
		}
	})
	idx--
	if idx < 0 {
		return nil
	}
	value := h.entries[idx]
	return &value
}

func (h *mvccExistenceHistory) latestCreateBefore(snapshotVersion ObjectVersion) *VersionedExistence {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.latestCreateBeforeUnsafe(snapshotVersion)
}

func (h *mvccExistenceHistory) latestCreateBeforeUnsafe(snapshotVersion ObjectVersion) *VersionedExistence {
	if len(h.entries) == 0 {
		return nil
	}
	idx, _ := slices.BinarySearchFunc(h.entries, VersionedExistence{Version: snapshotVersion}, func(a, b VersionedExistence) int {
		switch {
		case a.Version < b.Version:
			return -1
		case a.Version > b.Version:
			return 1
		default:
			return 0
		}
	})
	for idx--; idx >= 0; idx-- {
		if h.entries[idx].Exists {
			value := h.entries[idx]
			return &value
		}
	}
	return nil
}

func (h *mvccExistenceHistory) latestUnsafe() *VersionedExistence {
	if len(h.entries) == 0 {
		return nil
	}
	value := h.entries[len(h.entries)-1]
	return &value
}

type mvccValueHistory struct {
	mu      sync.RWMutex
	entries []VersionedValue
}

func (h *mvccValueHistory) append(next VersionedValue) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n := len(h.entries); n > 0 && next.Version < h.entries[n-1].Version {
		return fmt.Errorf("mvcc value history append out of order: latest=%d next=%d", h.entries[n-1].Version, next.Version)
	}
	h.entries = append(h.entries, next)
	return nil
}

func (h *mvccValueHistory) appendMergedBalance(next VersionedValue) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if n := len(h.entries); n > 0 && next.Version < h.entries[n-1].Version {
		return fmt.Errorf("mvcc value history append out of order: latest=%d next=%d", h.entries[n-1].Version, next.Version)
	}

	incomingWrite, ok := next.Value.BalanceWrite()
	if !ok {
		return fmt.Errorf("mvcc balance history append requires balance write value")
	}
	if n := len(h.entries); n > 0 {
		existingWrite, ok := h.entries[n-1].Value.BalanceWrite()
		if ok {
			merged, keep := mergeBalanceWrites(existingWrite, incomingWrite)
			if keep {
				next.Value = StateObjectValue{balance: merged}
			} else {
				next.Value = NewBalanceDeltaValue(false, uint256.NewInt(0))
			}
		}
	}

	h.entries = append(h.entries, next)
	return nil
}

func (h *mvccValueHistory) newestBeforeUnsafe(snapshotVersion ObjectVersion, minVersion ObjectVersion) *VersionedValue {
	if len(h.entries) == 0 {
		return nil
	}
	idx, _ := slices.BinarySearchFunc(h.entries, VersionedValue{Version: snapshotVersion}, func(a, b VersionedValue) int {
		switch {
		case a.Version < b.Version:
			return -1
		case a.Version > b.Version:
			return 1
		default:
			return 0
		}
	})
	idx--
	if idx < 0 || h.entries[idx].Version < minVersion {
		return nil
	}
	return &h.entries[idx]
}

func (h *mvccValueHistory) newestBefore(snapshotVersion ObjectVersion, minVersion ObjectVersion) *VersionedValue {
	h.mu.RLock()
	defer h.mu.RUnlock()
	entry := h.newestBeforeUnsafe(snapshotVersion, minVersion)
	if entry == nil {
		return nil
	}
	value := *entry
	return &value
}

func (h *mvccValueHistory) resolveNewestBalanceBefore(snapshotVersion ObjectVersion, minVersion ObjectVersion, baseBalanceGetter func() (*uint256.Int, error)) (*VersionedValue, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	lastEntry := h.newestBeforeUnsafe(snapshotVersion, minVersion)
	if lastEntry == nil {
		return nil, nil
	}
	if balanceWrite, ok := lastEntry.Value.BalanceWrite(); ok {
		if balanceWrite.Kind == BalanceWriteDelta {
			baseBalance, err := baseBalanceGetter()
			if err != nil {
				return nil, err
			}
			resolved := resolveBalanceWrite(baseBalance, balanceWrite)
			if resolved != nil {
				lastEntry.Value = NewBalanceSetValue(resolved)
			}
		}
	}
	value := *lastEntry
	return &value, nil
}

func (h *mvccValueHistory) latestAtOrAfterUnsafe(minVersion ObjectVersion) *VersionedValue {
	if len(h.entries) == 0 {
		return nil
	}
	last := &h.entries[len(h.entries)-1]
	if last.Version < minVersion {
		return nil
	}
	return last
}

func (h *mvccValueHistory) resolveLatestBalanceAtOrAfterUnsafe(minVersion ObjectVersion, base *uint256.Int) *VersionedValue {
	lastEntry := h.latestAtOrAfterUnsafe(minVersion)
	if lastEntry == nil {
		return nil
	}
	if balanceWrite, ok := lastEntry.Value.BalanceWrite(); ok {
		resolved := resolveBalanceWrite(base, balanceWrite)
		if resolved != nil {
			lastEntry.Value = NewBalanceSetValue(resolved)
		}
	}
	return lastEntry
}

func (s *mvccAccountObjectStates) objectHistory(key AccountFieldKey) *mvccValueHistory {
	switch key.Kind {
	case StateObjectBalance:
		return &s.balance
	case StateObjectNonce:
		return &s.nonce
	case StateObjectCodeHash:
		return &s.codeHash
	case StateObjectCode:
		return &s.code
	case StateObjectExtra:
		return &s.extra
	case StateObjectStorage:
		if history, ok := s.storage.Load(key.Slot); ok {
			return history.(*mvccValueHistory)
		}
		return nil
	default:
		return nil
	}
}

func (s *mvccAccountObjectStates) getOrCreateObjectHistory(key AccountFieldKey) *mvccValueHistory {
	switch key.Kind {
	case StateObjectBalance:
		return &s.balance
	case StateObjectNonce:
		return &s.nonce
	case StateObjectCodeHash:
		return &s.codeHash
	case StateObjectCode:
		return &s.code
	case StateObjectExtra:
		return &s.extra
	case StateObjectStorage:
		if history, ok := s.storage.Load(key.Slot); ok {
			return history.(*mvccValueHistory)
		}
		history := &mvccValueHistory{}
		actual, _ := s.storage.LoadOrStore(key.Slot, history)
		return actual.(*mvccValueHistory)
	default:
		return nil
	}
}

// StateDBMVCCBlockState keeps canonical in-block changes as per-object version histories.
// Reads resolve the newest committed predecessor strictly less than the provided snapshot version.
type StateDBMVCCBlockState struct {
	statedb  *state.StateDB
	txHashes []common.Hash

	objectStates sync.Map // map[common.Address]*mvccAccountObjectStates
	baseline     *stateReaderCache

	logsByTx      []atomic.Pointer[txLogs]
	preimagesByTx []atomic.Pointer[txPreimages]

	gasMeter stateAccessGasMeter
}

func NewStateDBMVCCBlockState(statedb *state.StateDB, txHashes []common.Hash, workerCount int, pricer StateAccessGasPricer) *StateDBMVCCBlockState {
	numTx := len(txHashes)
	return &StateDBMVCCBlockState{
		statedb:       statedb,
		txHashes:      txHashes,
		baseline:      newStateReaderCache(statedb, workerCount),
		logsByTx:      make([]atomic.Pointer[txLogs], numTx),
		preimagesByTx: make([]atomic.Pointer[txPreimages], numTx),
		gasMeter:      stateAccessGasMeter{pricer: pricer},
	}
}

func (b *StateDBMVCCBlockState) BindWorkerGasMeter(meter WorkerGasMeter) {
	b.gasMeter.meter = meter
}

func (b *StateDBMVCCBlockState) EstimateCommitGas(ws *TxWriteSet, logs []*types.Log, preimages map[common.Hash][]byte) (uint64, error) {
	return b.gasMeter.estimateCommitCost(ws, logs, preimages)
}

func (b *StateDBMVCCBlockState) getOrCreateAccount(addr common.Address) *mvccAccountObjectStates {
	account, ok := b.objectStates.Load(addr)
	if ok {
		return account.(*mvccAccountObjectStates)
	}
	created := &mvccAccountObjectStates{}
	account, _ = b.objectStates.LoadOrStore(addr, created)
	return account.(*mvccAccountObjectStates)
}

func (b *StateDBMVCCBlockState) loadAccount(addr common.Address) *mvccAccountObjectStates {
	if account, ok := b.objectStates.Load(addr); ok {
		return account.(*mvccAccountObjectStates)
	}
	return nil
}

// ========================== Functions for Cache Preload Helpers ============================

func (b *StateDBMVCCBlockState) preloadWrittenAccounts() error {
	var loadErr error
	b.objectStates.Range(func(addrRaw, writesRaw any) bool {
		addr := addrRaw.(common.Address)
		writes := writesRaw.(*mvccAccountObjectStates)
		cache, ok := b.baseline.loadAccountCache(addr)
		if !ok || cache == nil || cache.Data == nil {
			return true
		}
		writes.storage.Range(func(keyRaw, _ any) bool {
			slotKey := keyRaw.(common.Hash)
			storageCache, ok := b.baseline.loadStorageCache(addr, slotKey)
			if !ok || storageCache == nil {
				return true
			}
			if cache.Storage == nil {
				cache.Storage = make(map[common.Hash]common.Hash)
			}
			cache.Storage[slotKey] = *storageCache
			return true
		})
		if err := b.statedb.PreloadParallelAccount(cache); err != nil {
			loadErr = err
			return false
		}
		return true
	})
	return loadErr
}

// ========================== BlockState interface ============================

func (b *StateDBMVCCBlockState) Exists(addr common.Address, workerID int, snapshotVersion ObjectVersion) (*VersionedExistence, error) {
	// Check in-block changes
	account := b.loadAccount(addr)
	if account != nil {
		if entry := account.existence.newestBefore(snapshotVersion); entry != nil {
			return entry, nil
		}
	}
	// No writes, query the baseline reader
	cache, err := b.baseline.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return nil, err
	}
	return &VersionedExistence{Exists: cache != nil && cache.Data != nil, Version: COMMITTED_VERSION}, nil
}

func (b *StateDBMVCCBlockState) Read(addr common.Address, key AccountFieldKey, workerID int, snapshotVersion ObjectVersion) (*VersionedValue, error) {
	account := b.loadAccount(addr)
	if account != nil {
		create := account.existence.latestCreateBefore(snapshotVersion)
		minVersion := COMMITTED_VERSION
		if create != nil && key.Kind != StateObjectBalance {
			// Ignore all pre-create history for non-balance fields, even if the account was later deleted.
			minVersion = create.Version
		}
		if history := account.objectHistory(key); history != nil {
			if key.Kind == StateObjectBalance {
				if value, err := history.resolveNewestBalanceBefore(snapshotVersion, minVersion, func() (*uint256.Int, error) {
					cache, err := b.baseline.getOrLoadAccountCache(addr, workerID)
					if err != nil {
						return nil, fmt.Errorf("failed to check existence for address %v: %w", addr, err)
					}
					if cache != nil && cache.Data != nil {
						// The account exists -> return its balance.
						return cache.Data.Balance, nil
					}
					// The account does not exist at all -> return zero.
					return uint256.NewInt(0), nil
				}); err != nil {
					return nil, err
				} else if value != nil {
					return value, nil
				}
			} else if value := history.newestBefore(snapshotVersion, minVersion); value != nil {
				return value, nil
			}
		}
		if create != nil && key.Kind != StateObjectBalance {
			// The account was created in-block, but this field was never written in the current epoch.
			return &VersionedValue{Value: INITIAL_STATE_OBJECT_VALUE, Version: create.Version}, nil
		}
	}

	// No in-block changes, query the baseline reader and return committed state.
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
		value, err := b.baseline.getOrLoadStorage(addr, key.Slot, workerID)
		if err != nil {
			return nil, err
		}
		checkedValue := common.Hash{}
		if value != nil {
			checkedValue = *value
		}
		return &VersionedValue{Value: NewStorageValue(checkedValue), Version: COMMITTED_VERSION}, nil
	case StateObjectExtra:
		return &VersionedValue{Value: NewExtraValue(cache.Data.Extra), Version: COMMITTED_VERSION}, nil
	default:
		return nil, fmt.Errorf("unknown state object kind: %d", key.Kind)
	}
}

func (b *StateDBMVCCBlockState) Logs() []*types.Log {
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

func (b *StateDBMVCCBlockState) ApplyWriteSet(_ int, version ObjectVersion, _ int, ws *TxWriteSet) error {
	if ws == nil {
		return nil
	}

	addressesToPrefetch := make([][]byte, 0, len(ws.accounts))

	ws.Range(func(addr common.Address, writes *AccountWriteSet) {
		addressesToPrefetch = append(addressesToPrefetch, addr[:])
		account := b.getOrCreateAccount(addr)
		deleted := false
		switch writes.lifecycle {
		case lifecycleCreated:
			if err := account.existence.append(VersionedExistence{Exists: true, Version: version}); err != nil {
				panic(err)
			}
		case lifecycleDestructed, lifecycleCreatedAndDestructed:
			deleted = true
			if err := account.existence.append(VersionedExistence{Exists: false, Version: version}); err != nil {
				panic(err)
			}
		}

		if writes.balance != nil {
			if err := account.balance.appendMergedBalance(VersionedValue{Value: *writes.balance, Version: version}); err != nil {
				panic(err)
			}
		}

		if deleted {
			return
		}

		if writes.nonce != nil {
			if err := account.nonce.append(VersionedValue{Value: *writes.nonce, Version: version}); err != nil {
				panic(err)
			}
		}
		if writes.codeHash != nil {
			if err := account.codeHash.append(VersionedValue{Value: *writes.codeHash, Version: version}); err != nil {
				panic(err)
			}
		}
		if writes.code != nil {
			if err := account.code.append(VersionedValue{Value: *writes.code, Version: version}); err != nil {
				panic(err)
			}
		}
		if writes.extra != nil {
			if err := account.extra.append(VersionedValue{Value: *writes.extra, Version: version}); err != nil {
				panic(err)
			}
		}
		for slot, storageWrite := range writes.storage {
			if err := account.getOrCreateObjectHistory(StorageKey(slot)).append(VersionedValue{Value: *storageWrite, Version: version}); err != nil {
				panic(err)
			}
		}
	})
	b.statedb.Prefetch(addressesToPrefetch)
	return nil
}

func (b *StateDBMVCCBlockState) AddLogs(txIndex int, _ int, logs []*types.Log) error {
	if txIndex < 0 || txIndex >= len(b.logsByTx) {
		return fmt.Errorf("tx index %d out of range for logs", txIndex)
	}
	wrapped := txLogsPool.Get().(*txLogs)
	wrapped.entries = logs
	b.logsByTx[txIndex].Store(wrapped)
	return nil
}

func (b *StateDBMVCCBlockState) AddPreimages(txIndex int, _ int, preimages map[common.Hash][]byte) error {
	if txIndex < 0 || txIndex >= len(b.preimagesByTx) {
		return fmt.Errorf("tx index %d out of range for preimages", txIndex)
	}
	wrapped := txPreimagesPool.Get().(*txPreimages)
	wrapped.entries = preimages
	b.preimagesByTx[txIndex].Store(wrapped)
	return nil
}

func (b *StateDBMVCCBlockState) ValidateReadSet(rs *TxReadSet, snapshotVersion ObjectVersion, workerID int) bool {
	if rs == nil {
		return true
	}
	for addr, readSet := range rs.accounts {
		account := b.loadAccount(addr)
		if account == nil {
			// no in-block changes, all recorded versions must be committed versions
			if readSet.exists != nil && readSet.exists.Version != COMMITTED_VERSION {
				return false
			}
			if readSet.balance != nil {
				b.gasMeter.chargeValidationRead(workerID, BalanceKey())
				if readSet.balance.Version != COMMITTED_VERSION {
					return false
				}
			}
			if readSet.nonce != nil {
				b.gasMeter.chargeValidationRead(workerID, NonceKey())
				if readSet.nonce.Version != COMMITTED_VERSION {
					return false
				}
			}
			if readSet.codeHash != nil {
				b.gasMeter.chargeValidationRead(workerID, CodeHashKey())
				if readSet.codeHash.Version != COMMITTED_VERSION {
					return false
				}
			}
			if readSet.code != nil {
				b.gasMeter.chargeValidationRead(workerID, CodeKey())
				if readSet.code.Version != COMMITTED_VERSION {
					return false
				}
			}
			if readSet.extra != nil && readSet.extra.Version != COMMITTED_VERSION {
				return false
			}
			for slot, storageRead := range readSet.storage {
				b.gasMeter.chargeValidationRead(workerID, StorageKey(slot))
				if storageRead != nil && *storageRead != nil && (*storageRead).Version != COMMITTED_VERSION {
					return false
				}
			}
		} else {
			createVersion := COMMITTED_VERSION
			if entry := account.existence.latestCreateBefore(snapshotVersion); entry != nil {
				createVersion = entry.Version
			}

			if readSet.exists != nil {
				curExistsVersion := COMMITTED_VERSION
				if entry := account.existence.newestBefore(snapshotVersion); entry != nil {
					curExistsVersion = entry.Version
				}
				if readSet.exists.Version != curExistsVersion {
					return false
				}
			}

			var validateKeyVersion = func(account *mvccAccountObjectStates, key AccountFieldKey, recorded ObjectVersion) bool {
				// Mirror Read(): when the account was created in-block and this
				// non-balance field was never written since, Read returns
				// INITIAL_STATE_OBJECT_VALUE tagged with createVersion. Validate
				// must therefore treat createVersion as the "current" version when
				// the post-create object history is empty.
				//
				// Balance survives an in-block create (Read and WriteBack both
				// look it up with no create cutoff), so validation must not cut
				// the balance history off at createVersion either. Otherwise a
				// balance written before a later re-create of the same account
				// is invisible here, and every reader of it fails validation.
				currentVersion := COMMITTED_VERSION
				minVersion := COMMITTED_VERSION
				if createVersion != COMMITTED_VERSION && key.Kind != StateObjectBalance {
					currentVersion = createVersion
					minVersion = createVersion
				}
				if history := account.objectHistory(key); history != nil {
					if entry := history.newestBefore(snapshotVersion, minVersion); entry != nil {
						currentVersion = entry.Version
					}
				}
				return recorded == currentVersion
			}

			if readSet.balance != nil {
				b.gasMeter.chargeValidationRead(workerID, BalanceKey())
				if !validateKeyVersion(account, BalanceKey(), readSet.balance.Version) {
					return false
				}
			}

			if readSet.nonce != nil {
				b.gasMeter.chargeValidationRead(workerID, NonceKey())
				if !validateKeyVersion(account, NonceKey(), readSet.nonce.Version) {
					return false
				}
			}

			if readSet.codeHash != nil {
				b.gasMeter.chargeValidationRead(workerID, CodeHashKey())
				if !validateKeyVersion(account, CodeHashKey(), readSet.codeHash.Version) {
					return false
				}
			}

			if readSet.code != nil {
				b.gasMeter.chargeValidationRead(workerID, CodeKey())
				if !validateKeyVersion(account, CodeKey(), readSet.code.Version) {
					return false
				}
			}

			for slot, storageRead := range readSet.storage {
				b.gasMeter.chargeValidationRead(workerID, StorageKey(slot))
				if *storageRead == nil {
					continue
				}
				if !validateKeyVersion(account, StorageKey(slot), (*storageRead).Version) {
					return false
				}
			}

			if readSet.extra != nil {
				if !validateKeyVersion(account, ExtraKey(), readSet.extra.Version) {
					return false
				}
			}
		}
	}
	return true
}

func (b *StateDBMVCCBlockState) WriteBack(deleteEmptyObjects bool) error {
	if b == nil || b.statedb == nil {
		return fmt.Errorf("nil base state")
	}
	if err := b.preloadWrittenAccounts(); err != nil {
		return fmt.Errorf("failed to preload canonical state: %w", err)
	}
	b.objectStates.Range(func(k, v any) bool {
		addr := k.(common.Address)
		account := v.(*mvccAccountObjectStates)
		latestExistence := account.existence.latestUnsafe() // this is safe because wirte back happens without concurrent access.
		if latestExistence != nil {
			if latestExistence.Exists {
				b.statedb.CreateAccount(addr)
			} else {
				b.statedb.SelfDestruct(addr)
			}
		}

		if balance := account.balance.resolveLatestBalanceAtOrAfterUnsafe(COMMITTED_VERSION, b.statedb.GetBalance(addr)); balance != nil {
			if latestExistence == nil || latestExistence.Exists {
				if value, ok := balance.Value.Balance(); ok {
					b.statedb.SetBalance(addr, value)
				}
			}
		}

		minVersion := COMMITTED_VERSION
		if entry := account.existence.latestCreateBeforeUnsafe(ERROR_VERSION); entry != nil {
			// If the account was created in-block, ignore all pre-create history and only apply changes if the account still exists.
			minVersion = entry.Version
		}

		if nonce := account.nonce.latestAtOrAfterUnsafe(minVersion); nonce != nil {
			if value, ok := nonce.Value.Nonce(); ok {
				b.statedb.SetNonce(addr, value)
			}
		}

		if code := account.code.latestAtOrAfterUnsafe(minVersion); code != nil {
			if value, ok := code.Value.Code(); ok {
				b.statedb.SetCode(addr, value)
			}
		}

		account.storage.Range(func(slotRaw, historyRaw any) bool {
			slot := slotRaw.(common.Hash)
			history := historyRaw.(*mvccValueHistory)
			if storage := history.latestAtOrAfterUnsafe(minVersion); storage != nil {
				if value, ok := storage.Value.Storage(); ok {
					b.statedb.SetState(addr, slot, value, stateconf.SkipStateKeyTransformation())
				}
			}
			return true
		})

		if extra := account.extra.latestAtOrAfterUnsafe(minVersion); extra != nil {
			if value, ok := extra.Value.Extra(); ok {
				b.statedb.SetExtra(addr, value)
			}
		}

		return true
	})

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

func (b *StateDBMVCCBlockState) Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error) {
	if err := b.WriteBack(deleteEmptyObjects); err != nil {
		return common.Hash{}, err
	}
	return b.statedb.Commit(block, deleteEmptyObjects, opts...)
}

var _ BlockState = (*StateDBMVCCBlockState)(nil)
var _ CommitGasEstimator = (*StateDBMVCCBlockState)(nil)
