package parallel

import (
	"fmt"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/holiman/uint256"
)

// BlockSTM publishes speculative writes by (txIndex, incarnation). Internally
// the executor encodes those into ObjectVersion using:
//
//	encoded = (uint64(txIndex+1) << blockSTMVersionShift) | uint64(incarnation)
//
// so that the canonical COMMITTED_VERSION (=0) baseline never collides with a
// real publish, and a snapshot read for transaction t requests
// blockSTMSnapshotVersion(t), which excludes any predecessor written at txIndex
// >= t.
const blockSTMVersionShift = 32

// BlockSTMVersion encodes a (txIndex, incarnation) pair into ObjectVersion.
func BlockSTMVersion(txIndex int, incarnation uint32) ObjectVersion {
	if txIndex < 0 {
		panic(fmt.Sprintf("blockSTM: negative tx index %d", txIndex))
	}
	return ObjectVersion(uint64(txIndex+1)<<blockSTMVersionShift | uint64(incarnation))
}

// BlockSTMSnapshotVersion is the snapshot a worker uses while executing
// transaction txIndex. It is one past the largest possible predecessor
// publication, so newest-strictly-before semantics resolve to the rightmost
// concrete entry whose embedded txIndex is less than txIndex.
func BlockSTMSnapshotVersion(txIndex int) ObjectVersion {
	if txIndex < 0 {
		panic(fmt.Sprintf("blockSTM: negative tx index %d", txIndex))
	}
	return ObjectVersion(uint64(txIndex+1) << blockSTMVersionShift)
}

func blockSTMTxIndexFromVersion(v ObjectVersion) int {
	return int(uint64(v)>>blockSTMVersionShift) - 1
}

func blockSTMIncarnationFromVersion(v ObjectVersion) uint32 {
	return uint32(uint64(v) & ((uint64(1) << blockSTMVersionShift) - 1))
}

// blockSTMValueEntry records a single published (or estimate) version for a
// key. txIndex is the transaction that published it and incarnation
// distinguishes re-execution attempts of that same transaction.
type blockSTMValueEntry struct {
	txIndex     int
	incarnation uint32
	isEstimate  bool
	value       StateObjectValue
}

type blockSTMValueHistory struct {
	mu      sync.RWMutex
	entries []blockSTMValueEntry
}

type blockSTMExistenceEntry struct {
	txIndex     int
	incarnation uint32
	isEstimate  bool
	exists      bool
}

type blockSTMExistenceHistory struct {
	mu      sync.RWMutex
	entries []blockSTMExistenceEntry
}

type blockSTMAccountState struct {
	existence blockSTMExistenceHistory
	balance   blockSTMValueHistory
	nonce     blockSTMValueHistory
	codeHash  blockSTMValueHistory
	code      blockSTMValueHistory
	extra     blockSTMValueHistory
	storage   sync.Map // map[common.Hash]*blockSTMValueHistory
}

func (a *blockSTMAccountState) objectHistory(key AccountFieldKey) *blockSTMValueHistory {
	switch key.Kind {
	case StateObjectBalance:
		return &a.balance
	case StateObjectNonce:
		return &a.nonce
	case StateObjectCodeHash:
		return &a.codeHash
	case StateObjectCode:
		return &a.code
	case StateObjectExtra:
		return &a.extra
	case StateObjectStorage:
		if h, ok := a.storage.Load(key.Slot); ok {
			return h.(*blockSTMValueHistory)
		}
		return nil
	default:
		return nil
	}
}

func (a *blockSTMAccountState) getOrCreateObjectHistory(key AccountFieldKey) *blockSTMValueHistory {
	switch key.Kind {
	case StateObjectBalance:
		return &a.balance
	case StateObjectNonce:
		return &a.nonce
	case StateObjectCodeHash:
		return &a.codeHash
	case StateObjectCode:
		return &a.code
	case StateObjectExtra:
		return &a.extra
	case StateObjectStorage:
		if h, ok := a.storage.Load(key.Slot); ok {
			return h.(*blockSTMValueHistory)
		}
		created := &blockSTMValueHistory{}
		actual, _ := a.storage.LoadOrStore(key.Slot, created)
		return actual.(*blockSTMValueHistory)
	default:
		return nil
	}
}

// upsert inserts or replaces the entry for txIndex with the supplied
// incarnation/value pair. Entries are kept sorted by txIndex.
func (h *blockSTMValueHistory) upsert(txIndex int, incarnation uint32, value StateObjectValue) {
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := sort.Search(len(h.entries), func(i int) bool { return h.entries[i].txIndex >= txIndex })
	if idx < len(h.entries) && h.entries[idx].txIndex == txIndex {
		h.entries[idx].incarnation = incarnation
		h.entries[idx].isEstimate = false
		h.entries[idx].value = value
		return
	}
	h.entries = append(h.entries, blockSTMValueEntry{})
	copy(h.entries[idx+1:], h.entries[idx:])
	h.entries[idx] = blockSTMValueEntry{
		txIndex:     txIndex,
		incarnation: incarnation,
		isEstimate:  false,
		value:       value,
	}
}

// removeAt drops the entry written by txIndex (if any).
func (h *blockSTMValueHistory) removeAt(txIndex int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := sort.Search(len(h.entries), func(i int) bool { return h.entries[i].txIndex >= txIndex })
	if idx >= len(h.entries) || h.entries[idx].txIndex != txIndex {
		return
	}
	h.entries = slices.Delete(h.entries, idx, idx+1)
}

// markEstimateAt replaces the txIndex entry with an ESTIMATE marker. Returns
// the previous incarnation and true on success. If no entry exists for txIndex
// (e.g. the executor never published this key for that incarnation), reports
// false without modifying state.
func (h *blockSTMValueHistory) markEstimateAt(txIndex int) (uint32, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := sort.Search(len(h.entries), func(i int) bool { return h.entries[i].txIndex >= txIndex })
	if idx >= len(h.entries) || h.entries[idx].txIndex != txIndex {
		return 0, false
	}
	prev := h.entries[idx].incarnation
	h.entries[idx].isEstimate = true
	h.entries[idx].value = StateObjectValue{}
	return prev, true
}

// newestBefore returns a copy of the strictly-newest predecessor entry whose
// txIndex is less than txIndex, plus a flag indicating whether one was found.
func (h *blockSTMValueHistory) newestBefore(txIndex int) (blockSTMValueEntry, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	idx := sort.Search(len(h.entries), func(i int) bool { return h.entries[i].txIndex >= txIndex })
	if idx == 0 {
		return blockSTMValueEntry{}, false
	}
	return h.entries[idx-1], true
}

// finalEntry returns the entry with the highest txIndex if any, used during
// finalization.
func (h *blockSTMValueHistory) finalEntry() (blockSTMValueEntry, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.entries) == 0 {
		return blockSTMValueEntry{}, false
	}
	return h.entries[len(h.entries)-1], true
}

func (h *blockSTMValueHistory) hasEstimate() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for i := range h.entries {
		if h.entries[i].isEstimate {
			return true
		}
	}
	return false
}

// existence history operations.

func (h *blockSTMExistenceHistory) upsert(txIndex int, incarnation uint32, exists bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := sort.Search(len(h.entries), func(i int) bool { return h.entries[i].txIndex >= txIndex })
	if idx < len(h.entries) && h.entries[idx].txIndex == txIndex {
		h.entries[idx].incarnation = incarnation
		h.entries[idx].isEstimate = false
		h.entries[idx].exists = exists
		return
	}
	h.entries = append(h.entries, blockSTMExistenceEntry{})
	copy(h.entries[idx+1:], h.entries[idx:])
	h.entries[idx] = blockSTMExistenceEntry{
		txIndex:     txIndex,
		incarnation: incarnation,
		isEstimate:  false,
		exists:      exists,
	}
}

func (h *blockSTMExistenceHistory) removeAt(txIndex int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := sort.Search(len(h.entries), func(i int) bool { return h.entries[i].txIndex >= txIndex })
	if idx >= len(h.entries) || h.entries[idx].txIndex != txIndex {
		return
	}
	h.entries = slices.Delete(h.entries, idx, idx+1)
}

func (h *blockSTMExistenceHistory) markEstimateAt(txIndex int) (uint32, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := sort.Search(len(h.entries), func(i int) bool { return h.entries[i].txIndex >= txIndex })
	if idx >= len(h.entries) || h.entries[idx].txIndex != txIndex {
		return 0, false
	}
	prev := h.entries[idx].incarnation
	h.entries[idx].isEstimate = true
	return prev, true
}

func (h *blockSTMExistenceHistory) newestBefore(txIndex int) (blockSTMExistenceEntry, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	idx := sort.Search(len(h.entries), func(i int) bool { return h.entries[i].txIndex >= txIndex })
	if idx == 0 {
		return blockSTMExistenceEntry{}, false
	}
	return h.entries[idx-1], true
}

func (h *blockSTMExistenceHistory) finalEntry() (blockSTMExistenceEntry, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.entries) == 0 {
		return blockSTMExistenceEntry{}, false
	}
	return h.entries[len(h.entries)-1], true
}

func (h *blockSTMExistenceHistory) hasEstimate() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for i := range h.entries {
		if h.entries[i].isEstimate {
			return true
		}
	}
	return false
}

// txWrittenKeys tracks the keys written by a single (txIndex, incarnation)
// publication. The block state uses it to retract stale writes when an
// incarnation publishes a smaller key set than its predecessor and to mark
// estimates after a failed validation.
type txWrittenKeys struct {
	keys              []txWrittenKey
	lifecycleAccounts []common.Address
}

type txWrittenKey struct {
	addr common.Address
	key  AccountFieldKey
}

// StateDBBlockSTMBlockState maintains BlockSTM-style speculative writes per key
// as a sorted (txIndex, entry) history that can be inserted, replaced, removed,
// and converted into estimate markers as the scheduler progresses.
//
// Balance histories hold both BalanceWriteSet and BalanceWriteDelta entries:
// reads fold them through mergeBalanceWrites (aggregateBalanceBefore),
// validation also compares the folded value (validateBalanceRead), and
// finalization folds the whole history (foldBalanceForFinalization).
type StateDBBlockSTMBlockState struct {
	statedb  *state.StateDB
	txHashes []common.Hash

	// objectStates is map[common.Address]*blockSTMAccountState.
	objectStates sync.Map
	baseline     *stateReaderCache

	// tracked keys per (txIndex) for the currently-published incarnation.
	// Same-txIndex Record/ConvertWritesToEstimates calls are serialized by the
	// scheduler, so per-slot atomics are sufficient — no map-wide lock needed.
	writtenKeys []atomic.Pointer[txWrittenKeys]

	// recorded read sets per txIndex, used by ValidateReadSetAt.
	recordedRead []atomic.Pointer[TxReadSet]

	// per-tx logs and preimages (latest published incarnation wins).
	logsByTx      []atomic.Pointer[txLogs]
	preimagesByTx []atomic.Pointer[txPreimages]
}

// NewStateDBBlockSTMBlockState constructs the BlockSTM block state. workerCount
// must be at least 1 and sizes the baseline reader cache (one slot per worker
// for amortized reads against the underlying StateDB).
func NewStateDBBlockSTMBlockState(statedb *state.StateDB, txHashes []common.Hash, workerCount int) *StateDBBlockSTMBlockState {
	if workerCount <= 0 {
		workerCount = 1
	}
	return &StateDBBlockSTMBlockState{
		statedb:       statedb,
		txHashes:      txHashes,
		baseline:      newStateReaderCache(statedb, workerCount),
		writtenKeys:   make([]atomic.Pointer[txWrittenKeys], len(txHashes)),
		recordedRead:  make([]atomic.Pointer[TxReadSet], len(txHashes)),
		logsByTx:      make([]atomic.Pointer[txLogs], len(txHashes)),
		preimagesByTx: make([]atomic.Pointer[txPreimages], len(txHashes)),
	}
}

func (b *StateDBBlockSTMBlockState) loadAccount(addr common.Address) *blockSTMAccountState {
	if v, ok := b.objectStates.Load(addr); ok {
		return v.(*blockSTMAccountState)
	}
	return nil
}

func (b *StateDBBlockSTMBlockState) getOrCreateAccount(addr common.Address) *blockSTMAccountState {
	if v, ok := b.objectStates.Load(addr); ok {
		return v.(*blockSTMAccountState)
	}
	created := &blockSTMAccountState{}
	v, _ := b.objectStates.LoadOrStore(addr, created)
	return v.(*blockSTMAccountState)
}

// ============================ BlockState interface ============================

func (b *StateDBBlockSTMBlockState) Exists(addr common.Address, workerID int, snapshotVersion ObjectVersion) (*VersionedExistence, error) {
	txIndex := blockSTMTxIndexFromVersion(snapshotVersion)
	if account := b.loadAccount(addr); account != nil {
		entry, ok := account.existence.newestBefore(txIndex)
		if ok {
			if entry.isEstimate {
				return nil, &ErrEstimateDependency{BlockingTx: entry.txIndex}
			}
			return &VersionedExistence{
				Exists:  entry.exists,
				Version: BlockSTMVersion(entry.txIndex, entry.incarnation),
			}, nil
		}
	}
	cache, err := b.baseline.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return nil, err
	}
	return &VersionedExistence{Exists: cache != nil && cache.Data != nil, Version: COMMITTED_VERSION}, nil
}

func (b *StateDBBlockSTMBlockState) Read(addr common.Address, key AccountFieldKey, workerID int, snapshotVersion ObjectVersion) (*VersionedValue, error) {
	txIndex := blockSTMTxIndexFromVersion(snapshotVersion)
	if key.Kind == StateObjectBalance {
		return b.readBalance(addr, txIndex, workerID)
	}
	value, version, estimateTx, found := b.resolveFieldRead(b.loadAccount(addr), key, txIndex)
	if estimateTx >= 0 {
		return nil, &ErrEstimateDependency{BlockingTx: estimateTx}
	}
	if found {
		return &VersionedValue{Value: value, Version: version}, nil
	}
	return b.readBaseline(addr, key, workerID)
}

// resolveFieldRead resolves the value and version a reader at txIndex
// observes for a non-balance field, applying the lifecycle-visibility rule
// of WriteBack's shouldApplyField at snapshot granularity:
//   - a self-destruct shadows every non-balance field at the destruct's
//     version, even though the per-field history may still hold the
//     pre-destruct value (mirrors the canonical StateDB, where Finalise
//     deletes the object so later txs read nothing);
//   - a (re-)creation voids field writes older than itself, and an account
//     (re-)created in-block reads empty rather than falling through to the
//     baseline (CreateAccount resets every non-balance field).
//
// Both Read and validation's currentValueVersion MUST resolve through this
// helper: if validation resolves a version Read cannot record, a
// destruct-shadow read can never validate (abort/re-execute livelock,
// observed on mainnet block 26,416,130); if Read observes a value validation
// does not re-derive, a stale pre-destruct read validates clean (silent
// divergence). Balance is excluded — it is resolved by the aggregation fold,
// where a destruct's zeroing Set entry applies the shadow naturally.
//
// estimateTx >= 0 reports a blocking estimate; found=false means the reader
// falls through to the baseline at COMMITTED_VERSION. A field entry dead
// under the lifecycle rule never blocks on its estimate flag: it cannot
// affect the result, so depending on it would be a spurious dependency.
func (b *StateDBBlockSTMBlockState) resolveFieldRead(account *blockSTMAccountState, key AccountFieldKey, txIndex int) (value StateObjectValue, version ObjectVersion, estimateTx int, found bool) {
	if account == nil {
		return StateObjectValue{}, 0, -1, false
	}
	life, hasLife := account.existence.newestBefore(txIndex)
	if hasLife && life.isEstimate {
		return StateObjectValue{}, 0, life.txIndex, false
	}
	if hasLife && !life.exists {
		return StateObjectValue{}, BlockSTMVersion(life.txIndex, life.incarnation), -1, true
	}
	if history := account.objectHistory(key); history != nil {
		if entry, ok := history.newestBefore(txIndex); ok {
			if hasLife && entry.txIndex < life.txIndex {
				return StateObjectValue{}, BlockSTMVersion(life.txIndex, life.incarnation), -1, true
			}
			if entry.isEstimate {
				return StateObjectValue{}, 0, entry.txIndex, false
			}
			return entry.value, BlockSTMVersion(entry.txIndex, entry.incarnation), -1, true
		}
	}
	if hasLife {
		return StateObjectValue{}, BlockSTMVersion(life.txIndex, life.incarnation), -1, true
	}
	return StateObjectValue{}, 0, -1, false
}

// readBalance walks the per-account balance history, folding Set/Delta entries
// via mergeBalanceWrites. If an Estimate marker is encountered, the call
// returns ErrEstimateDependency so the caller (BaseTxnState/DeltaTxnState) can
// record the blocking tx on its txState. If the accumulator ends as a Delta,
// the baseline StateDB balance is fetched and the delta is resolved against
// it. The returned VersionedValue always carries a fully-resolved
// BalanceWriteSet so callers can operate on it without delta awareness, AND
// so validation's value-comparison can match the resolved form against future
// re-reads (a non-normalized empty StateObjectValue would compare unequal to
// a Set(0) and trigger spurious aborts).
func (b *StateDBBlockSTMBlockState) readBalance(addr common.Address, txIndex int, workerID int) (*VersionedValue, error) {
	account := b.loadAccount(addr)
	if account == nil {
		return b.baselineBalanceVersionedValue(addr, workerID)
	}
	resolved, latestVersion, estimateTx, hasAny, err := b.aggregateBalanceBefore(account, txIndex, func() (*uint256.Int, error) {
		return b.baselineBalance(addr, workerID)
	})
	if err != nil {
		return nil, err
	}
	if estimateTx >= 0 {
		return nil, &ErrEstimateDependency{BlockingTx: estimateTx}
	}
	if !hasAny {
		return b.baselineBalanceVersionedValue(addr, workerID)
	}
	return &VersionedValue{
		Value:   NewBalanceSetValue(resolved),
		Version: latestVersion,
	}, nil
}

// baselineBalanceVersionedValue wraps the underlying StateDB balance into a
// canonical Set-form VersionedValue at COMMITTED_VERSION. Always returns a
// BalanceWriteSet (never an empty StateObjectValue) so the value-comparison
// in validateBalanceRead is consistent regardless of whether the account
// exists in baseline.
func (b *StateDBBlockSTMBlockState) baselineBalanceVersionedValue(addr common.Address, workerID int) (*VersionedValue, error) {
	v, err := b.baselineBalance(addr, workerID)
	if err != nil {
		return nil, err
	}
	if v == nil {
		v = new(uint256.Int)
	}
	return &VersionedValue{Value: NewBalanceSetValue(v), Version: COMMITTED_VERSION}, nil
}

// aggregateBalanceBefore walks account.balance.entries in increasing txIndex
// order, accumulating Set/Delta entries for tx indexes strictly less than
// txIndex via mergeBalanceWrites. Returns:
//   - resolved: the fully-resolved Set value; nil when hasAny is false or
//     when the caller should propagate the estimate-dependency error.
//   - latestVersion: BlockSTMVersion of the highest concrete contributing
//     entry, or COMMITTED_VERSION when all contributing entries are baseline.
//   - estimateTx: the txIndex of the newest contributing Estimate, or -1 if
//     none. When non-negative the caller surfaces it as
//     ErrEstimateDependency so BaseTxnState can record it on its txState.
//   - hasAny: true when at least one contributing entry exists (concrete or
//     estimate). When false, callers should fall back to the baseline read
//     entirely.
//   - err: surfaced from the baseline getter.
//
// baselineGetter is invoked at most once and only when the accumulator ends
// in a Delta — Set terminators short-circuit the baseline lookup.
func (b *StateDBBlockSTMBlockState) aggregateBalanceBefore(
	account *blockSTMAccountState,
	txIndex int,
	baselineGetter func() (*uint256.Int, error),
) (resolved *uint256.Int, latestVersion ObjectVersion, estimateTx int, hasAny bool, err error) {
	estimateTx = -1
	latestVersion = COMMITTED_VERSION

	var acc *BalanceWrite // accumulator
	account.balance.mu.RLock()
	defer account.balance.mu.RUnlock()
	for i := range account.balance.entries {
		entry := &account.balance.entries[i]
		if entry.txIndex >= txIndex {
			break
		}
		hasAny = true
		if entry.isEstimate {
			// The newest contributing estimate wins so far; a later Set in
			// the loop will clear it (Set fully overrides prior history).
			estimateTx = entry.txIndex
			continue
		}
		incoming, ok := entry.value.BalanceWrite()
		if !ok {
			continue
		}
		// A Set entry resets the accumulator AND wipes any pending estimate
		// dependency: the Set fully determines the value at this point and
		// makes earlier estimates irrelevant.
		if incoming.Kind == BalanceWriteSet {
			estimateTx = -1
		}
		merged, keep := mergeBalanceWrites(acc, incoming)
		if keep {
			acc = merged
		} else {
			// Exact cancel of opposing deltas. The accumulator must remain a
			// Delta(+0) so the post-walk Delta branch resolves against
			// baseline (the sequential reference's net effect is no change).
			// Setting acc=nil here would make readBalance short-circuit to
			// Set(0) and validation self-consistently accept it, diverging
			// from sequential when baseline != 0.
			acc = &BalanceWrite{Kind: BalanceWriteDelta}
		}
		latestVersion = BlockSTMVersion(entry.txIndex, entry.incarnation)
	}

	if estimateTx >= 0 {
		return nil, 0, estimateTx, hasAny, nil
	}
	if acc == nil {
		// No concrete entries contributed (only an estimate-cleared-by-Set
		// pattern with no surviving accumulator, or no entries at all). Fall
		// back to baseline at COMMITTED_VERSION.
		return nil, COMMITTED_VERSION, -1, hasAny, nil
	}
	switch acc.Kind {
	case BalanceWriteSet:
		v := new(uint256.Int).Set(&acc.Set)
		return v, latestVersion, -1, hasAny, nil
	case BalanceWriteDelta:
		base, err := baselineGetter()
		if err != nil {
			return nil, 0, -1, hasAny, err
		}
		v := resolveBalanceWrite(base, acc)
		if v == nil {
			v = new(uint256.Int)
		}
		return v, latestVersion, -1, hasAny, nil
	default:
		return nil, 0, -1, hasAny, fmt.Errorf("block-stm: unknown balance write kind %d", acc.Kind)
	}
}

// baselineBalance returns the underlying StateDB's balance for addr. nil is
// returned for accounts that do not exist in the baseline (callers should
// treat that as zero).
func (b *StateDBBlockSTMBlockState) baselineBalance(addr common.Address, workerID int) (*uint256.Int, error) {
	cache, err := b.baseline.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return nil, err
	}
	if cache == nil || cache.Data == nil || cache.Data.Balance == nil {
		return new(uint256.Int), nil
	}
	return cache.Data.Balance, nil
}

func (b *StateDBBlockSTMBlockState) readBaseline(addr common.Address, key AccountFieldKey, workerID int) (*VersionedValue, error) {
	cache, err := b.baseline.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return nil, fmt.Errorf("baseline read for %v failed: %w", addr, err)
	}
	if cache == nil || cache.Data == nil {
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
		stored := common.Hash{}
		if value != nil {
			stored = *value
		}
		return &VersionedValue{Value: NewStorageValue(stored), Version: COMMITTED_VERSION}, nil
	case StateObjectExtra:
		return &VersionedValue{Value: NewExtraValue(cache.Data.Extra), Version: COMMITTED_VERSION}, nil
	default:
		return nil, fmt.Errorf("unknown state object kind: %d", key.Kind)
	}
}

func (b *StateDBBlockSTMBlockState) Logs() []*types.Log {
	total := 0
	for i := range b.logsByTx {
		if logs := b.logsByTx[i].Load(); logs != nil {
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

// ApplyWriteSet on a BlockSTM block state must not be invoked by the standard
// commit path: BlockSTM publishes writes via Record before committing in
// tx-index order at finalization time. Misuse is a wiring bug, so it
// panics.
func (b *StateDBBlockSTMBlockState) ApplyWriteSet(_ int, _ ObjectVersion, _ int, _ *TxWriteSet) error {
	panic("block-stm block state: ApplyWriteSet is not supported; the BlockSTM executor publishes via Record")
}

// AddLogs publishes the latest incarnation's logs for txIndex. The previous
// incarnation's wrapper is intentionally not returned to txLogsPool: a
// concurrent reader (Logs() or another Add path on the same tx) could be
// iterating it. Dropping it lets the GC reclaim once the last reader returns.
func (b *StateDBBlockSTMBlockState) AddLogs(txIndex int, _ int, logs []*types.Log) error {
	if txIndex < 0 || txIndex >= len(b.logsByTx) {
		return fmt.Errorf("tx index %d out of range for logs", txIndex)
	}
	b.logsByTx[txIndex].Store(&txLogs{entries: logs})
	return nil
}

// AddPreimages publishes the latest incarnation's preimages for txIndex.
// Same recycle-vs-race trade-off as AddLogs: no Pool.Put.
func (b *StateDBBlockSTMBlockState) AddPreimages(txIndex int, _ int, preimages map[common.Hash][]byte) error {
	if txIndex < 0 || txIndex >= len(b.preimagesByTx) {
		return fmt.Errorf("tx index %d out of range for preimages", txIndex)
	}
	b.preimagesByTx[txIndex].Store(&txPreimages{entries: preimages})
	return nil
}

// ValidateReadSet on the BlockSTM block state is a snapshot-based override of
// the BlockState contract. The BlockSTM executor uses ValidateReadSetAt
// instead, which derives the validating tx index from the snapshot version.
func (b *StateDBBlockSTMBlockState) ValidateReadSet(rs *TxReadSet, snapshotVersion ObjectVersion, workerID int) bool {
	txIndex := blockSTMTxIndexFromVersion(snapshotVersion)
	return b.validateReadSetAt(rs, txIndex, workerID)
}

// ============================ BlockSTM-specific publication API ============================

// Record publishes the (txIndex, incarnation)'s read and write sets. It returns
// didNotWriteNewKeys = true when the new write set is a key-subset of the
// previous incarnation's: the scheduler uses this to limit re-validation to
// just this transaction. (This is Block-STM's wrote_new_location
// optimization, Gelashvili et al., PPoPP '23, Algorithms 2 and 5. When keys
// are *removed* compared to the previous incarnation, successors may hold
// stale recorded versions of those keys — those will fail validation as the
// cursor next sweeps over them.)
//
// Both BalanceWriteSet and BalanceWriteDelta entries are accepted. Balance
// reads aggregate the per-key history backward via mergeBalanceWrites, and
// validation re-resolves both the latest contributing version and the
// aggregated value (see validateBalanceRead).
//
// Ordering: stale-key retraction runs *before* the new incarnation publishes
// so successor reads never observe a momentary mix of inc N's leftovers and
// inc N+1's writes.
func (b *StateDBBlockSTMBlockState) Record(txIndex int, incarnation uint32, readSet *TxReadSet, writeSet *TxWriteSet) bool {
	newKeys := collectWrittenKeys(writeSet)
	didNotWriteNewKeys := b.retractStalePrevWrites(txIndex, newKeys)
	b.applyWriteSetSpeculative(txIndex, incarnation, writeSet)

	b.recordedRead[txIndex].Store(readSet)

	return didNotWriteNewKeys
}

// collectWrittenKeys precomputes the (addr, AccountFieldKey) set the new
// incarnation will write so we can diff it against the previous incarnation
// before publishing the new history entries.
func collectWrittenKeys(ws *TxWriteSet) *txWrittenKeys {
	out := &txWrittenKeys{}
	if ws == nil {
		return out
	}
	ws.Range(func(addr common.Address, writes *AccountWriteSet) {
		switch writes.lifecycle {
		case lifecycleCreated, lifecycleDestructed, lifecycleCreatedAndDestructed:
			out.lifecycleAccounts = append(out.lifecycleAccounts, addr)
		}
		if writes.balance != nil {
			out.keys = append(out.keys, txWrittenKey{addr: addr, key: BalanceKey()})
		}
		if writes.nonce != nil {
			out.keys = append(out.keys, txWrittenKey{addr: addr, key: NonceKey()})
		}
		if writes.codeHash != nil {
			out.keys = append(out.keys, txWrittenKey{addr: addr, key: CodeHashKey()})
		}
		if writes.code != nil {
			out.keys = append(out.keys, txWrittenKey{addr: addr, key: CodeKey()})
		}
		if writes.extra != nil {
			out.keys = append(out.keys, txWrittenKey{addr: addr, key: ExtraKey()})
		}
		for slot := range writes.storage {
			out.keys = append(out.keys, txWrittenKey{addr: addr, key: StorageKey(slot)})
		}
	})
	return out
}

// applyWriteSetSpeculative inserts or replaces the (txIndex, incarnation)
// entries for every key in the new write set. Caller has already retracted
// any entries from the previous incarnation that this one no longer writes.
func (b *StateDBBlockSTMBlockState) applyWriteSetSpeculative(txIndex int, incarnation uint32, ws *TxWriteSet) {
	if ws == nil {
		return
	}
	ws.Range(func(addr common.Address, writes *AccountWriteSet) {
		account := b.getOrCreateAccount(addr)

		switch writes.lifecycle {
		case lifecycleCreated:
			account.existence.upsert(txIndex, incarnation, true)
		case lifecycleDestructed, lifecycleCreatedAndDestructed:
			account.existence.upsert(txIndex, incarnation, false)
		}

		if writes.balance != nil {
			account.balance.upsert(txIndex, incarnation, *writes.balance)
		}
		if writes.nonce != nil {
			account.nonce.upsert(txIndex, incarnation, *writes.nonce)
		}
		if writes.codeHash != nil {
			account.codeHash.upsert(txIndex, incarnation, *writes.codeHash)
		}
		if writes.code != nil {
			account.code.upsert(txIndex, incarnation, *writes.code)
		}
		if writes.extra != nil {
			account.extra.upsert(txIndex, incarnation, *writes.extra)
		}
		for slot, value := range writes.storage {
			account.getOrCreateObjectHistory(StorageKey(slot)).upsert(txIndex, incarnation, *value)
		}
	})
}

// retractStalePrevWrites diffs the new write key set against the previous
// incarnation's record and removes per-key history entries the new
// incarnation no longer publishes. Returns didNotWriteNewKeys = true when
// the new key set is a subset of the previous one (no genuinely new keys);
// the scheduler uses that flag to limit successor re-validation.
func (b *StateDBBlockSTMBlockState) retractStalePrevWrites(txIndex int, newKeys *txWrittenKeys) bool {
	prev := b.writtenKeys[txIndex].Swap(newKeys)

	if prev == nil {
		return newKeys == nil || (len(newKeys.keys) == 0 && len(newKeys.lifecycleAccounts) == 0)
	}

	newKeySet := make(map[txWrittenKey]struct{}, len(newKeys.keys))
	for _, k := range newKeys.keys {
		newKeySet[k] = struct{}{}
	}
	for _, k := range prev.keys {
		if _, ok := newKeySet[k]; ok {
			continue
		}
		if account := b.loadAccount(k.addr); account != nil {
			if history := account.objectHistory(k.key); history != nil {
				history.removeAt(txIndex)
			}
		}
	}

	newLifecycleSet := make(map[common.Address]struct{}, len(newKeys.lifecycleAccounts))
	for _, addr := range newKeys.lifecycleAccounts {
		newLifecycleSet[addr] = struct{}{}
	}
	for _, addr := range prev.lifecycleAccounts {
		if _, ok := newLifecycleSet[addr]; ok {
			continue
		}
		if account := b.loadAccount(addr); account != nil {
			account.existence.removeAt(txIndex)
		}
	}

	prevKeySet := make(map[txWrittenKey]struct{}, len(prev.keys))
	for _, k := range prev.keys {
		prevKeySet[k] = struct{}{}
	}
	prevLifecycleSet := make(map[common.Address]struct{}, len(prev.lifecycleAccounts))
	for _, addr := range prev.lifecycleAccounts {
		prevLifecycleSet[addr] = struct{}{}
	}
	for _, k := range newKeys.keys {
		if _, ok := prevKeySet[k]; !ok {
			return false
		}
	}
	for _, addr := range newKeys.lifecycleAccounts {
		if _, ok := prevLifecycleSet[addr]; !ok {
			return false
		}
	}
	return true
}

// ConvertWritesToEstimates marks every previously-published key for txIndex as
// an Estimate and returns the highest incarnation observed in the conversion.
// Successor reads that resolve to one of these keys will receive an estimate
// dependency on txIndex via Read. Panics if no incarnation has ever published
// for txIndex — the executor guards against that, so seeing it means the
// scheduler raced ahead of the publisher.
func (b *StateDBBlockSTMBlockState) ConvertWritesToEstimates(txIndex int) uint32 {
	prev := b.writtenKeys[txIndex].Load()
	if prev == nil {
		panic(fmt.Sprintf("block-stm: ConvertWritesToEstimates called on tx %d before any incarnation published", txIndex))
	}
	highest := uint32(0)
	for _, k := range prev.keys {
		account := b.loadAccount(k.addr)
		if account == nil {
			continue
		}
		history := account.objectHistory(k.key)
		if history == nil {
			continue
		}
		if inc, ok := history.markEstimateAt(txIndex); ok && inc > highest {
			highest = inc
		}
	}
	for _, addr := range prev.lifecycleAccounts {
		account := b.loadAccount(addr)
		if account == nil {
			continue
		}
		if inc, ok := account.existence.markEstimateAt(txIndex); ok && inc > highest {
			highest = inc
		}
	}
	return highest
}

// ValidateReadSetAt re-resolves every recorded read key at the validating
// transaction's index and reports whether all observed versions still match.
func (b *StateDBBlockSTMBlockState) ValidateReadSetAt(txIndex int, workerID int) bool {
	rs := b.recordedRead[txIndex].Load()
	return b.validateReadSetAt(rs, txIndex, workerID)
}

func (b *StateDBBlockSTMBlockState) validateReadSetAt(rs *TxReadSet, txIndex int, workerID int) bool {
	if rs == nil {
		return true
	}
	for addr, readSet := range rs.accounts {
		account := b.loadAccount(addr)

		if readSet.exists != nil {
			currentVersion, ok := b.currentExistsVersion(account, txIndex)
			if !ok {
				return false
			}
			if currentVersion != readSet.exists.Version {
				return false
			}
		}

		validateField := func(recorded ObjectVersion, key AccountFieldKey) bool {
			currentVersion, ok := b.currentValueVersion(account, key, txIndex)
			if !ok {
				return false
			}
			return currentVersion == recorded
		}

		if readSet.balance != nil && !b.validateBalanceRead(addr, account, txIndex, workerID, readSet.balance) {
			return false
		}
		if readSet.nonce != nil && !validateField(readSet.nonce.Version, NonceKey()) {
			return false
		}
		if readSet.codeHash != nil && !validateField(readSet.codeHash.Version, CodeHashKey()) {
			return false
		}
		if readSet.code != nil && !validateField(readSet.code.Version, CodeKey()) {
			return false
		}
		if readSet.extra != nil && !validateField(readSet.extra.Version, ExtraKey()) {
			return false
		}
		for slot, storageRead := range readSet.storage {
			if storageRead == nil || *storageRead == nil {
				continue
			}
			if !validateField((*storageRead).Version, StorageKey(slot)) {
				return false
			}
		}
	}
	return true
}

// currentValueVersion resolves the version a successor would observe right
// now for (account, key) at txIndex. The bool tells the caller whether the
// resolution is meaningful: an Estimate marker means we cannot validate yet
// (treat as mismatch and keep validation paused). Resolution goes through
// resolveFieldRead so validation observes exactly the version Read records —
// including the lifecycle shadow versions a destruct or (re-)creation
// imposes on every field, which the per-field history alone cannot produce.
func (b *StateDBBlockSTMBlockState) currentValueVersion(account *blockSTMAccountState, key AccountFieldKey, txIndex int) (ObjectVersion, bool) {
	_, version, estimateTx, found := b.resolveFieldRead(account, key, txIndex)
	if estimateTx >= 0 {
		return 0, false
	}
	if !found {
		return COMMITTED_VERSION, true
	}
	return version, true
}

func (b *StateDBBlockSTMBlockState) currentExistsVersion(account *blockSTMAccountState, txIndex int) (ObjectVersion, bool) {
	if account == nil {
		return COMMITTED_VERSION, true
	}
	entry, ok := account.existence.newestBefore(txIndex)
	if !ok {
		return COMMITTED_VERSION, true
	}
	if entry.isEstimate {
		return 0, false
	}
	return BlockSTMVersion(entry.txIndex, entry.incarnation), true
}

// validateBalanceRead checks both the latest contributing version AND the
// resolved aggregated value for a balance read. The value comparison is
// required because deltas commute under aggregation: an earlier predecessor
// publishing a new delta below the recorded latest version would not change
// the latest version but would change the visible balance. Without this
// check, BlockSTM with deltas would silently miss those changes (see
// TestBlockSTMDeltaValidationDetectsInsertedPredecessor).
func (b *StateDBBlockSTMBlockState) validateBalanceRead(addr common.Address, account *blockSTMAccountState, txIndex int, workerID int, recorded *VersionedValue) bool {
	if account == nil {
		return recorded.Version == COMMITTED_VERSION && balanceValuesEqual(recorded.Value, b.baselineBalanceValue(addr, workerID))
	}
	resolved, latestVersion, estimateTx, hasAny, err := b.aggregateBalanceBefore(account, txIndex, func() (*uint256.Int, error) {
		return b.baselineBalance(addr, workerID)
	})
	// An estimate predecessor short-circuits validation: re-execution after
	// the predecessor publishes will reach Read, which stashes a worker
	// dependency and drives the proper resume. The validator does NOT stash
	// here — the executor's tryValidationAbort + ConvertWritesToEstimates
	// flow already drives the right cascade.
	if err != nil || estimateTx >= 0 {
		return false
	}
	if !hasAny {
		return recorded.Version == COMMITTED_VERSION && balanceValuesEqual(recorded.Value, b.baselineBalanceValue(addr, workerID))
	}
	if latestVersion != recorded.Version {
		return false
	}
	return balanceValuesEqual(recorded.Value, NewBalanceSetValue(resolved))
}

// baselineBalanceValue returns the baseline balance wrapped as a
// StateObjectValue so the validator can compare it with the recorded read's
// Value field directly.
func (b *StateDBBlockSTMBlockState) baselineBalanceValue(addr common.Address, workerID int) StateObjectValue {
	v, err := b.baselineBalance(addr, workerID)
	if err != nil || v == nil {
		return NewBalanceSetValue(new(uint256.Int))
	}
	return NewBalanceSetValue(v)
}

// balanceValuesEqual compares two StateObjectValue instances assuming both
// hold a BalanceWriteSet (the canonical resolved form). Anything that does
// not contain a Set is treated as a mismatch.
func balanceValuesEqual(a, b StateObjectValue) bool {
	av, aok := a.Balance()
	bv, bok := b.Balance()
	if !aok || !bok {
		return false
	}
	return av.Cmp(bv) == 0
}

// foldBalanceForFinalization replays the entire balance history for an
// account, folding Set/Delta entries via mergeBalanceWrites. We do NOT skip
// based on lifecycleTxIndex because DestructAccount itself emits a Set(0)
// balance entry — and Set acts as a terminator inside mergeBalanceWrites,
// so a destruct followed by a re-create with new writes folds to exactly
// the post-destruct chain.
//
// Returns the final aggregated BalanceWrite or nil when no surviving entry
// exists. Caller must hold no concurrent writers — finalization runs after
// the scheduler has terminated.
func (b *StateDBBlockSTMBlockState) foldBalanceForFinalization(account *blockSTMAccountState) *BalanceWrite {
	var acc *BalanceWrite
	account.balance.mu.RLock()
	defer account.balance.mu.RUnlock()
	for i := range account.balance.entries {
		entry := &account.balance.entries[i]
		if entry.isEstimate {
			// Pre-finalization sanity check rejects estimates; if one slipped
			// through, treat it as no-op so we never resolve against stale data.
			continue
		}
		incoming, ok := entry.value.BalanceWrite()
		if !ok {
			continue
		}
		merged, keep := mergeBalanceWrites(acc, incoming)
		if keep {
			acc = merged
		} else {
			// Two opposing deltas cancelled exactly; reset to nil so the next
			// merge takes the existing-nil path.
			acc = nil
		}
	}
	return acc
}

// HasEstimates reports whether any per-key history still contains an Estimate
// marker. Finalization uses it as a sanity check: after the scheduler signals
// completion, no estimate should remain.
func (b *StateDBBlockSTMBlockState) HasEstimates() bool {
	hasEst := false
	b.objectStates.Range(func(_, v any) bool {
		account := v.(*blockSTMAccountState)
		if account.existence.hasEstimate() ||
			account.balance.hasEstimate() ||
			account.nonce.hasEstimate() ||
			account.codeHash.hasEstimate() ||
			account.code.hasEstimate() ||
			account.extra.hasEstimate() {
			hasEst = true
			return false
		}
		stop := false
		account.storage.Range(func(_, v any) bool {
			if v.(*blockSTMValueHistory).hasEstimate() {
				hasEst = true
				stop = true
				return false
			}
			return true
		})
		return !stop
	})
	return hasEst
}

// ============================ Finalization ============================

func (b *StateDBBlockSTMBlockState) WriteBack(deleteEmptyObjects bool) error {
	if b == nil || b.statedb == nil {
		return fmt.Errorf("nil base state")
	}
	if b.HasEstimates() {
		return fmt.Errorf("block-stm: estimates still present at finalization")
	}
	if err := b.preloadWrittenAccounts(); err != nil {
		return fmt.Errorf("failed to preload canonical state: %w", err)
	}

	b.objectStates.Range(func(k, v any) bool {
		addr := k.(common.Address)
		account := v.(*blockSTMAccountState)
		// Lifecycle resolves the canonical "exist" state for the account at the
		// end of the block. Per-field writes from txs strictly older than the
		// final lifecycle entry must be discarded: a CreateAccount in tx j
		// resets every field whose previous entry was tagged < j, and a
		// SelfDestruct skips non-balance fields entirely (mirroring
		// SequentialBlockState.ApplyWriteSet's destruct rule).
		lifecycleEntry, lifecyclePresent := account.existence.finalEntry()
		minTxIndex := -1
		if lifecyclePresent {
			minTxIndex = lifecycleEntry.txIndex
			if lifecycleEntry.exists {
				b.statedb.CreateAccount(addr)
			} else {
				b.statedb.SelfDestruct(addr)
			}
		}
		shouldApplyField := func(entry blockSTMValueEntry) bool {
			if !lifecyclePresent {
				return true
			}
			if entry.txIndex < minTxIndex {
				return false
			}
			// When the final lifecycle entry is a destruct, no non-balance
			// field write should survive — even if it post-dates the destruct,
			// the account no longer exists. Balance is handled separately
			// below because a destruct itself produces a zeroing balance entry.
			if !lifecycleEntry.exists {
				return false
			}
			return true
		}
		// Balance: fold the entire history via mergeBalanceWrites. The fold
		// applies destruct semantics naturally because DestructAccount emits a
		// zeroing Set entry that wipes prior values via Set-as-terminator.
		// We only skip the balance write entirely when the FINAL lifecycle
		// entry is a destruct — in that case the account no longer exists and
		// SetBalance would re-create it.
		if !lifecyclePresent || lifecycleEntry.exists {
			balanceFold := b.foldBalanceForFinalization(account)
			if balanceFold != nil {
				switch balanceFold.Kind {
				case BalanceWriteSet:
					v := balanceFold.Set
					b.statedb.SetBalance(addr, &v)
				case BalanceWriteDelta:
					baseBalance := b.statedb.GetBalance(addr)
					resolved := resolveBalanceWrite(baseBalance, balanceFold)
					if resolved == nil {
						resolved = new(uint256.Int)
					}
					b.statedb.SetBalance(addr, resolved)
				}
			}
		}
		if entry, ok := account.nonce.finalEntry(); ok && shouldApplyField(entry) {
			if v, ok := entry.value.Nonce(); ok {
				b.statedb.SetNonce(addr, v)
			}
		}
		if entry, ok := account.code.finalEntry(); ok && shouldApplyField(entry) {
			if v, ok := entry.value.Code(); ok {
				b.statedb.SetCode(addr, v)
			}
		}
		account.storage.Range(func(slotRaw, historyRaw any) bool {
			slot := slotRaw.(common.Hash)
			history := historyRaw.(*blockSTMValueHistory)
			if entry, ok := history.finalEntry(); ok && shouldApplyField(entry) {
				if v, ok := entry.value.Storage(); ok {
					b.statedb.SetState(addr, slot, v, stateconf.SkipStateKeyTransformation())
				}
			}
			return true
		})
		if entry, ok := account.extra.finalEntry(); ok && shouldApplyField(entry) {
			if v, ok := entry.value.Extra(); ok {
				b.statedb.SetExtra(addr, v)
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
			b.logsByTx[i].Store(nil)
		}
	}
	for i := range b.preimagesByTx {
		preimages := b.preimagesByTx[i].Load()
		if preimages != nil {
			for hash, image := range preimages.entries {
				b.statedb.AddPreimage(hash, image)
			}
			b.preimagesByTx[i].Store(nil)
		}
	}
	b.baseline.accumulateDurations(b.statedb)
	b.statedb.FinaliseHelper(deleteEmptyObjects, false)
	return nil
}

func (b *StateDBBlockSTMBlockState) Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error) {
	if err := b.WriteBack(deleteEmptyObjects); err != nil {
		return common.Hash{}, err
	}
	return b.statedb.Commit(block, deleteEmptyObjects, opts...)
}

// preloadWrittenAccounts installs each written account that the shared reader
// cache loaded, with the cached original values of its written slots, into the
// StateDB (PreloadParallelAccount), so the ordered WriteBack does not read
// those accounts and slots from the trie again.
func (b *StateDBBlockSTMBlockState) preloadWrittenAccounts() error {
	var loadErr error
	b.objectStates.Range(func(addrRaw, writesRaw any) bool {
		addr := addrRaw.(common.Address)
		writes := writesRaw.(*blockSTMAccountState)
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

var _ BlockState = (*StateDBBlockSTMBlockState)(nil)
