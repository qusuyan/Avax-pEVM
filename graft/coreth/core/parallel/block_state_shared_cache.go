package parallel

import (
	"fmt"
	"sync"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
)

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

// stateReaderCache serves speculative reads of the parent block's state. Each
// worker reads through its own state.ParallelReader (its own trie copy and
// hasher, at the StateDB's original root), so speculative execution never
// touches StateDB.stateObjects; one worker ID's reader is used by one goroutine
// at a time. Account and storage loads go through a shared load-once cache:
// the first caller loads the entry and closes its ready channel, later callers
// wait on that channel. Before WriteBack, every block state preloads the
// accounts it wrote into the StateDB (preloadWrittenAccounts).
type stateReaderCache struct {
	readers             []*state.ParallelReader
	accountCache        sync.Map // map[common.Address]*accountCacheEntry
	accountStorageCache sync.Map // map[common.Address]*sync.Map(slot -> *storageCacheEntry)
}

func newStateReaderCache(statedb *state.StateDB, workerCount int) *stateReaderCache {
	if workerCount <= 0 {
		workerCount = 1
	}
	readers := make([]*state.ParallelReader, workerCount)
	readers[0] = state.NewParallelReader(statedb)
	for i := 1; i < len(readers); i++ {
		readers[i] = readers[0].Copy()
	}
	return &stateReaderCache{readers: readers}
}

func (c *stateReaderCache) stateReaderForWorker(workerID int) (*state.ParallelReader, error) {
	if workerID < 0 || workerID >= len(c.readers) {
		return nil, fmt.Errorf("worker ID %d out of range [0,%d)", workerID, len(c.readers))
	}
	reader := c.readers[workerID]
	if reader == nil {
		return nil, fmt.Errorf("baseline reader for worker ID %d is not initialized", workerID)
	}
	return reader, nil
}

func (c *stateReaderCache) loadAccountCache(addr common.Address) (*state.ParallelAccountCache, bool) {
	value, ok := c.accountCache.Load(addr)
	if !ok {
		return nil, false
	}
	entry := value.(*accountCacheEntry)
	<-entry.ready
	return entry.value, true
}

func (c *stateReaderCache) getOrCreateAccountCacheEntry(addr common.Address) (*accountCacheEntry, bool) {
	if entry, ok := c.accountCache.Load(addr); ok {
		return entry.(*accountCacheEntry), true
	}
	created := &accountCacheEntry{ready: make(chan struct{})}
	entry, loaded := c.accountCache.LoadOrStore(addr, created)
	return entry.(*accountCacheEntry), loaded
}

func (c *stateReaderCache) getOrCreateAccountStorageCache(addr common.Address) *sync.Map {
	if cache, ok := c.accountStorageCache.Load(addr); ok {
		return cache.(*sync.Map)
	}
	created := &sync.Map{}
	cache, _ := c.accountStorageCache.LoadOrStore(addr, created)
	return cache.(*sync.Map)
}

func (c *stateReaderCache) loadStorageCache(addr common.Address, slot common.Hash) (*common.Hash, bool) {
	cache, ok := c.accountStorageCache.Load(addr)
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

func (c *stateReaderCache) getOrCreateStorageEntry(addr common.Address, slot common.Hash) (*storageCacheEntry, bool) {
	storage := c.getOrCreateAccountStorageCache(addr)
	if entry, ok := storage.Load(slot); ok {
		return entry.(*storageCacheEntry), true
	}
	created := &storageCacheEntry{ready: make(chan struct{})}
	entry, loaded := storage.LoadOrStore(slot, created)
	return entry.(*storageCacheEntry), loaded
}

func (c *stateReaderCache) getOrLoadAccountCache(addr common.Address, workerID int) (*state.ParallelAccountCache, error) {
	// Validate workerID before touching the cache. An invalid ID must not
	// poison the entry for subsequent callers that supply a valid ID.
	reader, err := c.stateReaderForWorker(workerID)
	if err != nil {
		return nil, err
	}
	entry, loaded := c.getOrCreateAccountCacheEntry(addr)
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

func (c *stateReaderCache) getOrLoadStorage(addr common.Address, slot common.Hash, workerID int) (*common.Hash, error) {
	if value, ok := c.loadStorageCache(addr, slot); ok {
		return value, nil
	}
	entry, loaded := c.getOrCreateStorageEntry(addr, slot)
	if loaded {
		<-entry.ready
		return entry.value, entry.err
	}
	account, err := c.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		entry.err = err
		close(entry.ready)
		return nil, err
	}
	if account == nil || account.Data == nil {
		close(entry.ready)
		return nil, nil
	}
	reader, err := c.stateReaderForWorker(workerID)
	if err != nil {
		entry.err = err
		close(entry.ready)
		return nil, err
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

func (c *stateReaderCache) nilOutReader(workerID int) {
	if workerID >= 0 && workerID < len(c.readers) {
		c.readers[workerID] = nil
	}
}

func (c *stateReaderCache) accumulateDurations(statedb *state.StateDB) {
	if c == nil || statedb == nil {
		return
	}
	for _, reader := range c.readers {
		if reader != nil {
			reader.AccumulateDurations(statedb)
		}
	}
}
