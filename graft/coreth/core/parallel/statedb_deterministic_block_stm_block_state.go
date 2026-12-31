package parallel

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/ava-labs/libevm/common"
	"github.com/ava-labs/libevm/core/state"
	"github.com/ava-labs/libevm/core/types"
	"github.com/ava-labs/libevm/libevm/stateconf"
	"github.com/holiman/uint256"
)

// The deterministic BlockSTM store separates the two roles the original
// BlockSTM store packed into one version number:
//
//   - Entry IDENTITY reuses BlockSTMVersion(txIndex, incarnation) unchanged.
//     It names which publication a reader observed; read sets record it and
//     validation compares it.
//   - GAS is a per-entry filter field. A reader at snapshot (startGas,
//     readerTx) sees exactly the entries with entry.gas < startGas AND
//     entry.txIndex < readerTx. Gas never participates in identity
//     comparisons and identity never participates in gas filtering.
//
// The snapshot is the only value that carries both gas and the reader's
// identity, because the BlockState interface forwards a single scalar. It
// packs 48 bits of gas above 16 bits of (txIndex+1), mirroring the
// deterministic executor's packing. Snapshots are never stored and never
// compared against entry versions.
const detBlockSTMSnapshotTxShift = 16

// DetBlockSTMMaxTxCount bounds the block size the snapshot packing supports:
// txIndex+1 must fit in 16 bits.
const DetBlockSTMMaxTxCount = (1 << detBlockSTMSnapshotTxShift) - 1

// DetBlockSTMSnapshotVersion packs a read cutoff for transaction readerTx at
// worker gas `gas`. The +1 keeps COMMITTED_VERSION (0) unambiguous.
func DetBlockSTMSnapshotVersion(gas uint64, readerTx int) ObjectVersion {
	if readerTx < 0 || readerTx >= DetBlockSTMMaxTxCount {
		panic(fmt.Sprintf("det-block-stm: reader tx index %d out of snapshot range", readerTx))
	}
	if gas >= 1<<(64-detBlockSTMSnapshotTxShift) {
		panic(fmt.Sprintf("det-block-stm: gas %d exceeds snapshot packing range", gas))
	}
	return ObjectVersion(gas<<detBlockSTMSnapshotTxShift | uint64(readerTx+1))
}

func detBlockSTMSnapshotGas(v ObjectVersion) uint64 {
	return uint64(v) >> detBlockSTMSnapshotTxShift
}

func detBlockSTMSnapshotTxIndex(v ObjectVersion) int {
	return int(uint64(v)&((1<<detBlockSTMSnapshotTxShift)-1)) - 1
}

// detEntryKind distinguishes the three append-only publication kinds. The
// store never mutates or removes an entry once appended; superseding
// information is expressed by appending a newer entry at a higher gas stamp.
type detEntryKind uint8

const (
	// detEntryConcrete is a real published value.
	detEntryConcrete detEntryKind = iota
	// detEntryEstimate marks an aborted incarnation's key: the value is
	// unknown until the transaction re-publishes. Readers that resolve to an
	// estimate report an ErrEstimateDependency.
	detEntryEstimate
	// detEntryRetract records that the incarnation which published it no
	// longer writes this key. Readers skip the column and fall through to
	// earlier transactions (or baseline). Without retract marks, a dropped
	// key's column would end in an estimate forever and later readers would
	// livelock on it.
	detEntryRetract
)

type detValueEntry struct {
	gas         uint64
	incarnation uint32
	kind        detEntryKind
	value       StateObjectValue // valid only for detEntryConcrete
}

// detValueColumn holds one transaction's publications for one key, in
// strictly increasing gas order. Monotonicity is guaranteed by the
// scheduler's bump discipline (estimates land above the publish they
// invalidate; the next incarnation publishes above the estimate) and is
// asserted on append.
type detValueColumn struct {
	txIndex int
	entries []detValueEntry
}

// contributionBefore returns the entry with the highest gas < cutoffGas, or
// ok=false when every entry is at or above the cutoff.
func (c *detValueColumn) contributionBefore(cutoffGas uint64) (detValueEntry, bool) {
	idx := sort.Search(len(c.entries), func(i int) bool { return c.entries[i].gas >= cutoffGas })
	if idx == 0 {
		return detValueEntry{}, false
	}
	return c.entries[idx-1], true
}

type detValueHistory struct {
	mu      sync.RWMutex
	columns []detValueColumn // sorted by txIndex
}

// append inserts the entry into txIndex's column, creating the column with a
// sorted insert on first touch. Panics if gas is not strictly above the
// column's latest entry: publications for one transaction are serialized by
// the scheduler and stamped at strictly increasing clock values, so a
// violation means a scheduler bug.
func (h *detValueHistory) append(txIndex int, entry detValueEntry) {
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := sort.Search(len(h.columns), func(i int) bool { return h.columns[i].txIndex >= txIndex })
	if idx < len(h.columns) && h.columns[idx].txIndex == txIndex {
		col := &h.columns[idx]
		if n := len(col.entries); n > 0 && entry.gas <= col.entries[n-1].gas {
			panic(fmt.Sprintf("det-block-stm: non-monotone publication for tx %d: gas %d after %d", txIndex, entry.gas, col.entries[n-1].gas))
		}
		col.entries = append(col.entries, entry)
		return
	}
	h.columns = append(h.columns, detValueColumn{})
	copy(h.columns[idx+1:], h.columns[idx:])
	h.columns[idx] = detValueColumn{txIndex: txIndex, entries: []detValueEntry{entry}}
}

// hasDanglingEstimate reports whether any column's FINAL entry is an
// estimate. Estimates lower in a column are legitimate superseded history in
// the append-only model.
func (h *detValueHistory) hasDanglingEstimate() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for i := range h.columns {
		entries := h.columns[i].entries
		if n := len(entries); n > 0 && entries[n-1].kind == detEntryEstimate {
			return true
		}
	}
	return false
}

// detFieldContribution is a resolved per-key read: the winning column's
// transaction plus its visible entry.
type detFieldContribution struct {
	txIndex int
	entry   detValueEntry
}

// resolveField walks columns from the highest txIndex < readerTx downward
// and returns the first contribution that is not a retract. found=false
// means every column was invisible or retracted and the caller should fall
// through to the baseline.
func (h *detValueHistory) resolveField(cutoffGas uint64, readerTx int) (detFieldContribution, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	idx := sort.Search(len(h.columns), func(i int) bool { return h.columns[i].txIndex >= readerTx })
	for i := idx - 1; i >= 0; i-- {
		entry, ok := h.columns[i].contributionBefore(cutoffGas)
		if !ok || entry.kind == detEntryRetract {
			continue
		}
		return detFieldContribution{txIndex: h.columns[i].txIndex, entry: entry}, true
	}
	return detFieldContribution{}, false
}

// foldBalance implements the decreasing-order balance fold. Walking down from
// the highest txIndex < readerTx: retracts are skipped, deltas merge
// commutatively into an accumulator, the first Set terminates the walk, and
// an estimate encountered before any Set is by construction uncleared (a
// clearing Set from a higher tx would have terminated the walk first) and
// reports a dependency.
//
// Returns:
//   - resolved: the folded balance, already resolved against baseline when
//     no Set terminated the walk; nil when estimateTx >= 0 or hasAny=false.
//   - latestVersion: BlockSTMVersion of the first (highest-tx) concrete
//     contribution, the "latest contributing version" recorded in read sets.
//   - estimateTx: blocking predecessor, or -1.
//   - hasAny: whether any concrete contribution existed. When false the
//     caller falls back to the plain baseline read at COMMITTED_VERSION;
//     retracted columns deliberately do NOT count (the all-retracted case
//     must read baseline, not Set(0)).
func (h *detValueHistory) foldBalance(
	cutoffGas uint64,
	readerTx int,
	baselineGetter func() (*uint256.Int, error),
) (resolved *uint256.Int, latestVersion ObjectVersion, estimateTx int, hasAny bool, err error) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	estimateTx = -1
	latestVersion = COMMITTED_VERSION
	var acc *BalanceWrite // delta-only accumulator

	idx := sort.Search(len(h.columns), func(i int) bool { return h.columns[i].txIndex >= readerTx })
	for i := idx - 1; i >= 0; i-- {
		entry, ok := h.columns[i].contributionBefore(cutoffGas)
		if !ok || entry.kind == detEntryRetract {
			continue
		}
		if entry.kind == detEntryEstimate {
			return nil, 0, h.columns[i].txIndex, hasAny, nil
		}
		incoming, ok := entry.value.BalanceWrite()
		if !ok {
			continue
		}
		if !hasAny {
			hasAny = true
			latestVersion = BlockSTMVersion(h.columns[i].txIndex, entry.incarnation)
		}
		if incoming.Kind == BalanceWriteSet {
			// Terminator: everything below is shadowed. Apply the deltas
			// accumulated from higher transactions on top of the Set value.
			result := new(uint256.Int).Set(&incoming.Set)
			if acc != nil {
				result = resolveBalanceWrite(result, acc)
				if result == nil {
					result = new(uint256.Int)
				}
			}
			return result, latestVersion, -1, true, nil
		}
		// Delta: merge into the accumulator. Deltas commute, so merging in
		// decreasing txIndex order yields the same sum as the serialization
		// order. An exact cancel keeps an explicit zero delta (never nil) so
		// the walk continues and resolves against whatever terminates it.
		merged, keep := mergeBalanceWrites(acc, incoming)
		if keep {
			acc = merged
		} else {
			acc = &BalanceWrite{Kind: BalanceWriteDelta}
		}
	}

	if !hasAny {
		return nil, COMMITTED_VERSION, -1, false, nil
	}
	base, err := baselineGetter()
	if err != nil {
		return nil, 0, -1, true, err
	}
	result := resolveBalanceWrite(base, acc)
	if result == nil {
		result = new(uint256.Int)
	}
	return result, latestVersion, -1, true, nil
}

// Existence mirrors the value history with a boolean payload.

type detExistenceEntry struct {
	gas         uint64
	incarnation uint32
	kind        detEntryKind
	exists      bool
}

type detExistenceColumn struct {
	txIndex int
	entries []detExistenceEntry
}

func (c *detExistenceColumn) contributionBefore(cutoffGas uint64) (detExistenceEntry, bool) {
	idx := sort.Search(len(c.entries), func(i int) bool { return c.entries[i].gas >= cutoffGas })
	if idx == 0 {
		return detExistenceEntry{}, false
	}
	return c.entries[idx-1], true
}

type detExistenceHistory struct {
	mu      sync.RWMutex
	columns []detExistenceColumn
}

func (h *detExistenceHistory) append(txIndex int, entry detExistenceEntry) {
	h.mu.Lock()
	defer h.mu.Unlock()
	idx := sort.Search(len(h.columns), func(i int) bool { return h.columns[i].txIndex >= txIndex })
	if idx < len(h.columns) && h.columns[idx].txIndex == txIndex {
		col := &h.columns[idx]
		if n := len(col.entries); n > 0 && entry.gas <= col.entries[n-1].gas {
			panic(fmt.Sprintf("det-block-stm: non-monotone lifecycle publication for tx %d: gas %d after %d", txIndex, entry.gas, col.entries[n-1].gas))
		}
		col.entries = append(col.entries, entry)
		return
	}
	h.columns = append(h.columns, detExistenceColumn{})
	copy(h.columns[idx+1:], h.columns[idx:])
	h.columns[idx] = detExistenceColumn{txIndex: txIndex, entries: []detExistenceEntry{entry}}
}

func (h *detExistenceHistory) hasDanglingEstimate() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for i := range h.columns {
		entries := h.columns[i].entries
		if n := len(entries); n > 0 && entries[n-1].kind == detEntryEstimate {
			return true
		}
	}
	return false
}

type detExistenceContribution struct {
	txIndex int
	entry   detExistenceEntry
}

func (h *detExistenceHistory) resolve(cutoffGas uint64, readerTx int) (detExistenceContribution, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	idx := sort.Search(len(h.columns), func(i int) bool { return h.columns[i].txIndex >= readerTx })
	for i := idx - 1; i >= 0; i-- {
		entry, ok := h.columns[i].contributionBefore(cutoffGas)
		if !ok || entry.kind == detEntryRetract {
			continue
		}
		return detExistenceContribution{txIndex: h.columns[i].txIndex, entry: entry}, true
	}
	return detExistenceContribution{}, false
}

type detAccountState struct {
	existence detExistenceHistory
	balance   detValueHistory
	nonce     detValueHistory
	codeHash  detValueHistory
	code      detValueHistory
	extra     detValueHistory
	storage   sync.Map // map[common.Hash]*detValueHistory
}

func (a *detAccountState) objectHistory(key AccountFieldKey) *detValueHistory {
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
			return h.(*detValueHistory)
		}
		return nil
	default:
		return nil
	}
}

func (a *detAccountState) getOrCreateObjectHistory(key AccountFieldKey) *detValueHistory {
	if key.Kind != StateObjectStorage {
		return a.objectHistory(key)
	}
	if h, ok := a.storage.Load(key.Slot); ok {
		return h.(*detValueHistory)
	}
	created := &detValueHistory{}
	actual, _ := a.storage.LoadOrStore(key.Slot, created)
	return actual.(*detValueHistory)
}

// detRecordedReadSet is one publication's read set, stamped so validation
// can select the read set as a pure function of its cutoff. A last-wins
// pointer would be a wall-clock race: a newer incarnation publishing during
// a validation could swap it in some runs and not others.
type detRecordedReadSet struct {
	gas         uint64
	incarnation uint32
	readSet     *TxReadSet
}

// StateDBDeterministicBlockSTMBlockState is the multi-version store for the
// deterministic-block-stm executor (Rota-BlockSTM).
// It is append-only: publications, estimate marks, and retraction marks are
// all appended entries; history is never mutated, which is what makes reads
// at any gas cutoff well-defined for the whole run.
//
// Validation reads never advance any worker clock.
type StateDBDeterministicBlockSTMBlockState struct {
	statedb  *state.StateDB
	txHashes []common.Hash

	// objectStates is map[common.Address]*detAccountState.
	objectStates sync.Map
	baseline     *stateReaderCache

	// writtenKeys tracks, per transaction, the latest published incarnation's
	// key set (concrete writes only; retracted keys drop out). Publications
	// for one transaction are serialized by the scheduler, so per-slot
	// atomics suffice.
	writtenKeys []atomic.Pointer[txWrittenKeys]

	// recordedReads holds each transaction's stamped read-set list. Appends
	// are serialized per transaction (copy-on-append); validators load the
	// slice and select by stamp.
	recordedReads []atomic.Pointer[[]detRecordedReadSet]

	// per-tx logs and preimages (latest published incarnation wins; only
	// finalization reads them, after publication has quiesced).
	logsByTx      []atomic.Pointer[txLogs]
	preimagesByTx []atomic.Pointer[txPreimages]
}

// NewStateDBDeterministicBlockSTMBlockState constructs the store. workerCount
// sizes the baseline reader cache. Panics when the block exceeds the
// snapshot packing's transaction bound; the executor factory checks this
// first, so the panic marks a wiring bug.
func NewStateDBDeterministicBlockSTMBlockState(statedb *state.StateDB, txHashes []common.Hash, workerCount int) *StateDBDeterministicBlockSTMBlockState {
	if len(txHashes) > DetBlockSTMMaxTxCount {
		panic(fmt.Sprintf("det-block-stm: tx count %d exceeds snapshot packing limit %d", len(txHashes), DetBlockSTMMaxTxCount))
	}
	if workerCount <= 0 {
		workerCount = 1
	}
	return &StateDBDeterministicBlockSTMBlockState{
		statedb:       statedb,
		txHashes:      txHashes,
		baseline:      newStateReaderCache(statedb, workerCount),
		writtenKeys:   make([]atomic.Pointer[txWrittenKeys], len(txHashes)),
		recordedReads: make([]atomic.Pointer[[]detRecordedReadSet], len(txHashes)),
		logsByTx:      make([]atomic.Pointer[txLogs], len(txHashes)),
		preimagesByTx: make([]atomic.Pointer[txPreimages], len(txHashes)),
	}
}

func (b *StateDBDeterministicBlockSTMBlockState) loadAccount(addr common.Address) *detAccountState {
	if v, ok := b.objectStates.Load(addr); ok {
		return v.(*detAccountState)
	}
	return nil
}

func (b *StateDBDeterministicBlockSTMBlockState) getOrCreateAccount(addr common.Address) *detAccountState {
	if v, ok := b.objectStates.Load(addr); ok {
		return v.(*detAccountState)
	}
	created := &detAccountState{}
	v, _ := b.objectStates.LoadOrStore(addr, created)
	return v.(*detAccountState)
}

// ============================ BlockState interface ============================

func (b *StateDBDeterministicBlockSTMBlockState) Exists(addr common.Address, workerID int, snapshotVersion ObjectVersion) (*VersionedExistence, error) {
	cutoffGas := detBlockSTMSnapshotGas(snapshotVersion)
	readerTx := detBlockSTMSnapshotTxIndex(snapshotVersion)
	if account := b.loadAccount(addr); account != nil {
		if c, ok := account.existence.resolve(cutoffGas, readerTx); ok {
			if c.entry.kind == detEntryEstimate {
				return nil, &ErrEstimateDependency{BlockingTx: c.txIndex}
			}
			return &VersionedExistence{
				Exists:  c.entry.exists,
				Version: BlockSTMVersion(c.txIndex, c.entry.incarnation),
			}, nil
		}
	}
	cache, err := b.baseline.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return nil, err
	}
	return &VersionedExistence{Exists: cache != nil && cache.Data != nil, Version: COMMITTED_VERSION}, nil
}

func (b *StateDBDeterministicBlockSTMBlockState) Read(addr common.Address, key AccountFieldKey, workerID int, snapshotVersion ObjectVersion) (*VersionedValue, error) {
	cutoffGas := detBlockSTMSnapshotGas(snapshotVersion)
	readerTx := detBlockSTMSnapshotTxIndex(snapshotVersion)
	if key.Kind == StateObjectBalance {
		return b.readBalance(addr, cutoffGas, readerTx, workerID)
	}
	value, version, estimateTx, found := b.resolveFieldRead(b.loadAccount(addr), key, cutoffGas, readerTx)
	if estimateTx >= 0 {
		return nil, &ErrEstimateDependency{BlockingTx: estimateTx}
	}
	if found {
		return &VersionedValue{Value: value, Version: version}, nil
	}
	return b.readBaseline(addr, key, workerID)
}

// resolveFieldRead resolves the value and version a reader at (cutoffGas,
// readerTx) observes for a non-balance field. It applies the lifecycle rule
// of the BlockSTM store's resolveFieldRead (and of WriteBack's
// shouldApplyField) to the entries visible at the cutoff:
//   - a self-destruct shadows every non-balance field at the destruct's
//     version, even though the per-field history may still hold the
//     pre-destruct value;
//   - a (re-)creation voids field entries from older transactions: such a
//     field reads empty at the creation's version (CreateAccount resets every
//     non-balance field). Without this, a slot written by a transaction that
//     created and self-destructed a contract would leak into a later
//     re-creation at the same address. Unlike the BlockSTM store, a field
//     with no visible entry still falls through to the baseline at
//     COMMITTED_VERSION, which keeps read versions unchanged for accounts
//     created in the block; this is exact unless the account existed before
//     the block with a non-empty nonce, code or storage and was destroyed
//     and re-created in it, which EIP-6780 rules out for a pre-existing
//     contract.
//
// Read and validation's currentFieldVersion both resolve through this
// helper, so validation re-derives exactly the version Read records. Balance
// is excluded: the fold resolves it, and a destruct's zeroing Set entry
// applies the shadow there.
//
// estimateTx >= 0 reports a blocking estimate; found=false means the reader
// falls through to the baseline at COMMITTED_VERSION. A field entry voided by
// the lifecycle rule never blocks on its estimate: it cannot affect the
// result, so depending on it would be a spurious dependency.
func (b *StateDBDeterministicBlockSTMBlockState) resolveFieldRead(account *detAccountState, key AccountFieldKey, cutoffGas uint64, readerTx int) (value StateObjectValue, version ObjectVersion, estimateTx int, found bool) {
	if account == nil {
		return StateObjectValue{}, 0, -1, false
	}
	life, hasLife := account.existence.resolve(cutoffGas, readerTx)
	var lifeVersion ObjectVersion
	if hasLife {
		if life.entry.kind == detEntryEstimate {
			return StateObjectValue{}, 0, life.txIndex, false
		}
		lifeVersion = BlockSTMVersion(life.txIndex, life.entry.incarnation)
		if !life.entry.exists {
			return StateObjectValue{}, lifeVersion, -1, true
		}
	}
	if history := account.objectHistory(key); history != nil {
		if c, ok := history.resolveField(cutoffGas, readerTx); ok {
			if hasLife && c.txIndex < life.txIndex {
				return StateObjectValue{}, lifeVersion, -1, true
			}
			if c.entry.kind == detEntryEstimate {
				return StateObjectValue{}, 0, c.txIndex, false
			}
			return c.entry.value, BlockSTMVersion(c.txIndex, c.entry.incarnation), -1, true
		}
	}
	return StateObjectValue{}, 0, -1, false
}

// readBalance runs the decreasing-order fold. The result always carries a
// fully-resolved BalanceWriteSet so callers (BaseTxnState/DeltaTxnState) and
// validation's value comparison operate on a canonical form.
func (b *StateDBDeterministicBlockSTMBlockState) readBalance(addr common.Address, cutoffGas uint64, readerTx int, workerID int) (*VersionedValue, error) {
	account := b.loadAccount(addr)
	if account == nil {
		return b.baselineBalanceVersionedValue(addr, workerID)
	}
	resolved, latestVersion, estimateTx, hasAny, err := account.balance.foldBalance(cutoffGas, readerTx, func() (*uint256.Int, error) {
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
	return &VersionedValue{Value: NewBalanceSetValue(resolved), Version: latestVersion}, nil
}

func (b *StateDBDeterministicBlockSTMBlockState) baselineBalanceVersionedValue(addr common.Address, workerID int) (*VersionedValue, error) {
	v, err := b.baselineBalance(addr, workerID)
	if err != nil {
		return nil, err
	}
	if v == nil {
		v = new(uint256.Int)
	}
	return &VersionedValue{Value: NewBalanceSetValue(v), Version: COMMITTED_VERSION}, nil
}

func (b *StateDBDeterministicBlockSTMBlockState) baselineBalance(addr common.Address, workerID int) (*uint256.Int, error) {
	cache, err := b.baseline.getOrLoadAccountCache(addr, workerID)
	if err != nil {
		return nil, err
	}
	if cache == nil || cache.Data == nil || cache.Data.Balance == nil {
		return new(uint256.Int), nil
	}
	return cache.Data.Balance, nil
}

func (b *StateDBDeterministicBlockSTMBlockState) readBaseline(addr common.Address, key AccountFieldKey, workerID int) (*VersionedValue, error) {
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

func (b *StateDBDeterministicBlockSTMBlockState) Logs() []*types.Log {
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

// ApplyWriteSet must not be invoked on this store: the deterministic
// BlockSTM executor publishes via Record. Misuse is a wiring bug, so panic
// per the loud-fail policy shared with the existing BlockSTM store.
func (b *StateDBDeterministicBlockSTMBlockState) ApplyWriteSet(_ int, _ ObjectVersion, _ int, _ *TxWriteSet) error {
	panic("det-block-stm block state: ApplyWriteSet is not supported; the executor publishes via Record")
}

// AddLogs publishes the latest incarnation's logs. Previous wrappers are not
// pooled: a concurrent Logs() reader could still be iterating them.
func (b *StateDBDeterministicBlockSTMBlockState) AddLogs(txIndex int, _ int, logs []*types.Log) error {
	if txIndex < 0 || txIndex >= len(b.logsByTx) {
		return fmt.Errorf("tx index %d out of range for logs", txIndex)
	}
	b.logsByTx[txIndex].Store(&txLogs{entries: logs})
	return nil
}

func (b *StateDBDeterministicBlockSTMBlockState) AddPreimages(txIndex int, _ int, preimages map[common.Hash][]byte) error {
	if txIndex < 0 || txIndex >= len(b.preimagesByTx) {
		return fmt.Errorf("tx index %d out of range for preimages", txIndex)
	}
	b.preimagesByTx[txIndex].Store(&txPreimages{entries: preimages})
	return nil
}

// ValidateReadSet adapts the BlockState interface to ValidateReadSetAt by
// decoding (cutoffGas, txIndex) from the snapshot.
func (b *StateDBDeterministicBlockSTMBlockState) ValidateReadSet(rs *TxReadSet, snapshotVersion ObjectVersion, workerID int) bool {
	return b.validateReadSet(rs, detBlockSTMSnapshotGas(snapshotVersion), detBlockSTMSnapshotTxIndex(snapshotVersion), workerID)
}

// ============================ Publication API ============================

// Record publishes (txIndex, incarnation)'s read and write sets at gas stamp
// endGas. Returns didNotWriteNewKeys — true when the new write-key set is a
// subset of the previous incarnation's (for a first publication: true iff
// the write set is empty) — which the scheduler uses to scope the
// publication's validation rewind to a point rewind instead of a sweep.
//
// Retraction: keys the previous incarnation wrote that this one does not get
// an appended Retract entry at the same stamp. Nothing is ever deleted.
//
// No tearing is possible: every reader's cutoff — execution snapshot and
// validation cutoff alike — equals its claim gas and admits only entries
// stamped strictly below it. A fact stamped g is published while its
// producer's clock is exactly g, and that clock passes g only at the
// end-of-task bump, after the publication completes; the least-gas gate
// admits a claim at p only when every other clock is >= p, so everything
// below p has wall-landed and facts stamped exactly p are invisible.
func (b *StateDBDeterministicBlockSTMBlockState) Record(txIndex int, incarnation uint32, endGas uint64, readSet *TxReadSet, writeSet *TxWriteSet) bool {
	newKeys := collectWrittenKeys(writeSet)
	prev := b.writtenKeys[txIndex].Swap(newKeys)

	didNotWriteNewKeys := b.appendRetractions(txIndex, incarnation, endGas, prev, newKeys)
	b.appendWriteSet(txIndex, incarnation, endGas, writeSet)
	b.appendRecordedReadSet(txIndex, incarnation, endGas, readSet)

	return didNotWriteNewKeys
}

// appendRetractions diffs the previous incarnation's key set against the new
// one, appending Retract entries for dropped keys, and reports whether the
// new set introduced no new keys.
func (b *StateDBDeterministicBlockSTMBlockState) appendRetractions(txIndex int, incarnation uint32, endGas uint64, prev, newKeys *txWrittenKeys) bool {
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
				history.append(txIndex, detValueEntry{gas: endGas, incarnation: incarnation, kind: detEntryRetract})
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
			account.existence.append(txIndex, detExistenceEntry{gas: endGas, incarnation: incarnation, kind: detEntryRetract})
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

func (b *StateDBDeterministicBlockSTMBlockState) appendWriteSet(txIndex int, incarnation uint32, endGas uint64, ws *TxWriteSet) {
	if ws == nil {
		return
	}
	ws.Range(func(addr common.Address, writes *AccountWriteSet) {
		account := b.getOrCreateAccount(addr)

		switch writes.lifecycle {
		case lifecycleCreated:
			account.existence.append(txIndex, detExistenceEntry{gas: endGas, incarnation: incarnation, kind: detEntryConcrete, exists: true})
		case lifecycleDestructed, lifecycleCreatedAndDestructed:
			account.existence.append(txIndex, detExistenceEntry{gas: endGas, incarnation: incarnation, kind: detEntryConcrete, exists: false})
		}

		if writes.balance != nil {
			account.balance.append(txIndex, detValueEntry{gas: endGas, incarnation: incarnation, kind: detEntryConcrete, value: *writes.balance})
		}
		if writes.nonce != nil {
			account.nonce.append(txIndex, detValueEntry{gas: endGas, incarnation: incarnation, kind: detEntryConcrete, value: *writes.nonce})
		}
		if writes.codeHash != nil {
			account.codeHash.append(txIndex, detValueEntry{gas: endGas, incarnation: incarnation, kind: detEntryConcrete, value: *writes.codeHash})
		}
		if writes.code != nil {
			account.code.append(txIndex, detValueEntry{gas: endGas, incarnation: incarnation, kind: detEntryConcrete, value: *writes.code})
		}
		if writes.extra != nil {
			account.extra.append(txIndex, detValueEntry{gas: endGas, incarnation: incarnation, kind: detEntryConcrete, value: *writes.extra})
		}
		for slot, value := range writes.storage {
			account.getOrCreateObjectHistory(StorageKey(slot)).append(txIndex, detValueEntry{gas: endGas, incarnation: incarnation, kind: detEntryConcrete, value: *value})
		}
	})
}

func (b *StateDBDeterministicBlockSTMBlockState) appendRecordedReadSet(txIndex int, incarnation uint32, endGas uint64, readSet *TxReadSet) {
	prev := b.recordedReads[txIndex].Load()
	var next []detRecordedReadSet
	if prev != nil {
		next = make([]detRecordedReadSet, len(*prev), len(*prev)+1)
		copy(next, *prev)
	}
	next = append(next, detRecordedReadSet{gas: endGas, incarnation: incarnation, readSet: readSet})
	b.recordedReads[txIndex].Store(&next)
}

// AppendEstimates marks every key of txIndex's latest published incarnation
// as an estimate at gas stamp `gas` (the failing validation's strict cutoff,
// i.e. its claim position; claim eligibility places the validated
// publication strictly below it, so the estimate supersedes that publication
// with no extra bump). The aborted incarnation number is carried for
// identity/debugging; within a column, gas order alone determines
// supersession.
func (b *StateDBDeterministicBlockSTMBlockState) AppendEstimates(txIndex int, incarnation uint32, gas uint64) {
	prev := b.writtenKeys[txIndex].Load()
	if prev == nil {
		panic(fmt.Sprintf("det-block-stm: AppendEstimates called on tx %d before any incarnation published", txIndex))
	}
	for _, k := range prev.keys {
		account := b.loadAccount(k.addr)
		if account == nil {
			continue
		}
		if history := account.objectHistory(k.key); history != nil {
			history.append(txIndex, detValueEntry{gas: gas, incarnation: incarnation, kind: detEntryEstimate})
		}
	}
	for _, addr := range prev.lifecycleAccounts {
		account := b.loadAccount(addr)
		if account == nil {
			continue
		}
		account.existence.append(txIndex, detExistenceEntry{gas: gas, incarnation: incarnation, kind: detEntryEstimate})
	}
}

// ============================ Validation ============================

// ValidateReadSetAt re-resolves txIndex's recorded reads at cutoffGas and
// reports whether every observed version (and, for balance, value) still
// matches. The read set is selected from the stamped list: the publication
// with the highest stamp < cutoffGas.
func (b *StateDBDeterministicBlockSTMBlockState) ValidateReadSetAt(txIndex int, cutoffGas uint64, workerID int) bool {
	rs := b.selectRecordedReadSet(txIndex, cutoffGas)
	return b.validateReadSet(rs, cutoffGas, txIndex, workerID)
}

// RecordedReadCountAt counts the entries a validation of txIndex at
// cutoffGas would re-check: each account's recorded existence read plus each
// present field read (balance, nonce, code hash, code, extra) plus its
// recorded storage-slot reads. Deterministic for a given (txIndex,
// cutoffGas): the stamped-list rule selects the same publication.
func (b *StateDBDeterministicBlockSTMBlockState) RecordedReadCountAt(txIndex int, cutoffGas uint64) uint64 {
	rs := b.selectRecordedReadSet(txIndex, cutoffGas)
	if rs == nil {
		return 0
	}
	var n uint64
	for _, acct := range rs.accounts {
		if acct.exists != nil {
			n++
		}
		if acct.balance != nil {
			n++
		}
		if acct.nonce != nil {
			n++
		}
		if acct.codeHash != nil {
			n++
		}
		if acct.code != nil {
			n++
		}
		if acct.extra != nil {
			n++
		}
		n += uint64(len(acct.storage))
	}
	return n
}

func (b *StateDBDeterministicBlockSTMBlockState) selectRecordedReadSet(txIndex int, cutoffGas uint64) *TxReadSet {
	if txIndex < 0 || txIndex >= len(b.recordedReads) {
		return nil
	}
	listPtr := b.recordedReads[txIndex].Load()
	if listPtr == nil {
		return nil
	}
	list := *listPtr
	for i := len(list) - 1; i >= 0; i-- {
		if list[i].gas < cutoffGas {
			return list[i].readSet
		}
	}
	return nil
}

// validateReadSet re-resolves every recorded read through the FULL read rule
// — including the lifecycle gating of resolveFieldRead — so a read served by
// a destruct or (re-)creation re-resolves to the lifecycle entry's version
// and passes while that lifecycle entry stands, as in the BlockSTM store's
// currentValueVersion. Walking only the field history would make such reads
// mismatch forever and livelock.
func (b *StateDBDeterministicBlockSTMBlockState) validateReadSet(rs *TxReadSet, cutoffGas uint64, readerTx int, workerID int) bool {
	if rs == nil {
		return true
	}
	for addr, reads := range rs.accounts {
		if reads == nil {
			continue
		}
		account := b.loadAccount(addr)

		if reads.exists != nil {
			currentVersion, ok := b.currentExistsVersion(account, cutoffGas, readerTx)
			if !ok || currentVersion != reads.exists.Version {
				return false
			}
		}
		if reads.balance != nil && !b.validateBalanceRead(addr, account, cutoffGas, readerTx, workerID, reads.balance) {
			return false
		}

		validateField := func(recorded ObjectVersion, key AccountFieldKey) bool {
			currentVersion, ok := b.currentFieldVersion(account, key, cutoffGas, readerTx)
			return ok && currentVersion == recorded
		}
		if reads.nonce != nil && !validateField(reads.nonce.Version, NonceKey()) {
			return false
		}
		if reads.codeHash != nil && !validateField(reads.codeHash.Version, CodeHashKey()) {
			return false
		}
		if reads.code != nil && !validateField(reads.code.Version, CodeKey()) {
			return false
		}
		if reads.extra != nil && !validateField(reads.extra.Version, ExtraKey()) {
			return false
		}
		for slot, storageRead := range reads.storage {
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

// currentFieldVersion resolves the version a reader at (cutoffGas, readerTx)
// would observe for a non-balance key right now, through resolveFieldRead as
// Read does. ok=false means the resolution hit an estimate (cannot validate
// yet — treat as mismatch).
func (b *StateDBDeterministicBlockSTMBlockState) currentFieldVersion(account *detAccountState, key AccountFieldKey, cutoffGas uint64, readerTx int) (ObjectVersion, bool) {
	_, version, estimateTx, found := b.resolveFieldRead(account, key, cutoffGas, readerTx)
	if estimateTx >= 0 {
		return 0, false
	}
	if !found {
		return COMMITTED_VERSION, true
	}
	return version, true
}

func (b *StateDBDeterministicBlockSTMBlockState) currentExistsVersion(account *detAccountState, cutoffGas uint64, readerTx int) (ObjectVersion, bool) {
	if account == nil {
		return COMMITTED_VERSION, true
	}
	c, ok := account.existence.resolve(cutoffGas, readerTx)
	if !ok {
		return COMMITTED_VERSION, true
	}
	if c.entry.kind == detEntryEstimate {
		return 0, false
	}
	return BlockSTMVersion(c.txIndex, c.entry.incarnation), true
}

// validateBalanceRead checks both the latest contributing version and the
// re-folded value. The value comparison is load-bearing: a predecessor's
// later-published delta lands below the recorded contributor in txIndex
// order without changing the latest contributing version (see
// TestDetBlockSTMValidationCatchesDeltaBelowLatest).
func (b *StateDBDeterministicBlockSTMBlockState) validateBalanceRead(addr common.Address, account *detAccountState, cutoffGas uint64, readerTx int, workerID int, recorded *VersionedValue) bool {
	if account == nil {
		return recorded.Version == COMMITTED_VERSION && balanceValuesEqual(recorded.Value, b.baselineBalanceValue(addr, workerID))
	}
	resolved, latestVersion, estimateTx, hasAny, err := account.balance.foldBalance(cutoffGas, readerTx, func() (*uint256.Int, error) {
		return b.baselineBalance(addr, workerID)
	})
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

func (b *StateDBDeterministicBlockSTMBlockState) baselineBalanceValue(addr common.Address, workerID int) StateObjectValue {
	v, err := b.baselineBalance(addr, workerID)
	if err != nil || v == nil {
		return NewBalanceSetValue(new(uint256.Int))
	}
	return NewBalanceSetValue(v)
}

// ============================ Finalization ============================

// HasDanglingEstimates reports whether any column's final entry is an
// estimate. After the scheduler terminates, none may remain.
func (b *StateDBDeterministicBlockSTMBlockState) HasDanglingEstimates() bool {
	hasEst := false
	b.objectStates.Range(func(_, v any) bool {
		account := v.(*detAccountState)
		if account.existence.hasDanglingEstimate() ||
			account.balance.hasDanglingEstimate() ||
			account.nonce.hasDanglingEstimate() ||
			account.codeHash.hasDanglingEstimate() ||
			account.code.hasDanglingEstimate() ||
			account.extra.hasDanglingEstimate() {
			hasEst = true
			return false
		}
		stop := false
		account.storage.Range(func(_, h any) bool {
			if h.(*detValueHistory).hasDanglingEstimate() {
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

// finalCutoffGas is a gas cutoff above every possible stamp, used to evaluate
// the end-of-block view through the same resolution helpers as live reads.
const finalCutoffGas = ^uint64(0)

// WriteBack folds the end-of-block view into the underlying StateDB. Runs
// after the scheduler has terminated; no concurrent access.
func (b *StateDBDeterministicBlockSTMBlockState) WriteBack(deleteEmptyObjects bool) error {
	if b == nil || b.statedb == nil {
		return fmt.Errorf("nil base state")
	}
	if b.HasDanglingEstimates() {
		return fmt.Errorf("det-block-stm: estimates still present at finalization")
	}
	if err := b.preloadWrittenAccounts(); err != nil {
		return fmt.Errorf("failed to preload canonical state: %w", err)
	}

	finalReaderTx := len(b.txHashes)

	b.objectStates.Range(func(k, v any) bool {
		addr := k.(common.Address)
		account := v.(*detAccountState)

		// Lifecycle: the winning (highest-tx, non-retract) contribution at
		// the end-of-block cutoff decides existence. Field writes from
		// transactions older than the lifecycle event are discarded, and no
		// non-balance field survives a final destruct — mirroring the
		// existing BlockSTM WriteBack.
		lifecycle, lifecyclePresent := account.existence.resolve(finalCutoffGas, finalReaderTx)
		minTxIndex := -1
		if lifecyclePresent {
			minTxIndex = lifecycle.txIndex
			if lifecycle.entry.exists {
				b.statedb.CreateAccount(addr)
			} else {
				b.statedb.SelfDestruct(addr)
			}
		}
		shouldApplyField := func(entryTx int) bool {
			if !lifecyclePresent {
				return true
			}
			if entryTx < minTxIndex {
				return false
			}
			return lifecycle.entry.exists
		}

		// Balance: fold the final contributions. Skipped entirely when the
		// final lifecycle is a destruct (SetBalance would re-create the
		// account); the destruct itself published a zeroing Set entry that
		// terminates any fold below it.
		if !lifecyclePresent || lifecycle.entry.exists {
			resolved, _, estimateTx, hasAny, err := account.balance.foldBalance(finalCutoffGas, finalReaderTx, func() (*uint256.Int, error) {
				return b.statedb.GetBalance(addr), nil
			})
			if err == nil && estimateTx < 0 && hasAny {
				b.statedb.SetBalance(addr, resolved)
			}
		}
		if c, ok := account.nonce.resolveField(finalCutoffGas, finalReaderTx); ok && shouldApplyField(c.txIndex) {
			if v, ok := c.entry.value.Nonce(); ok {
				b.statedb.SetNonce(addr, v)
			}
		}
		if c, ok := account.code.resolveField(finalCutoffGas, finalReaderTx); ok && shouldApplyField(c.txIndex) {
			if v, ok := c.entry.value.Code(); ok {
				b.statedb.SetCode(addr, v)
			}
		}
		account.storage.Range(func(slotRaw, historyRaw any) bool {
			slot := slotRaw.(common.Hash)
			history := historyRaw.(*detValueHistory)
			if c, ok := history.resolveField(finalCutoffGas, finalReaderTx); ok && shouldApplyField(c.txIndex) {
				if v, ok := c.entry.value.Storage(); ok {
					b.statedb.SetState(addr, slot, v, stateconf.SkipStateKeyTransformation())
				}
			}
			return true
		})
		if c, ok := account.extra.resolveField(finalCutoffGas, finalReaderTx); ok && shouldApplyField(c.txIndex) {
			if v, ok := c.entry.value.Extra(); ok {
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

func (b *StateDBDeterministicBlockSTMBlockState) Commit(block uint64, deleteEmptyObjects bool, opts ...stateconf.StateDBCommitOption) (common.Hash, error) {
	if err := b.WriteBack(deleteEmptyObjects); err != nil {
		return common.Hash{}, err
	}
	return b.statedb.Commit(block, deleteEmptyObjects, opts...)
}

// preloadWrittenAccounts installs each written account that the shared reader
// cache loaded, with the cached original values of its written slots, into the
// StateDB (PreloadParallelAccount), so the ordered WriteBack does not read
// those accounts and slots from the trie again.
func (b *StateDBDeterministicBlockSTMBlockState) preloadWrittenAccounts() error {
	var loadErr error
	b.objectStates.Range(func(addrRaw, writesRaw any) bool {
		addr := addrRaw.(common.Address)
		writes := writesRaw.(*detAccountState)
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

var _ BlockState = (*StateDBDeterministicBlockSTMBlockState)(nil)
