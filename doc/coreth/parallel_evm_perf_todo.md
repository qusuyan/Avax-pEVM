# Parallel EVM Performance TODO

This note tracks concrete optimization opportunities identified while profiling
the Parallel EVM path. The focus is on the end-to-end path through
`InsertChain() -> Process() -> ApplyMessage()`, plus the follow-on validation
and commit costs that currently erase the speculative execution gains.

## TODO List

### 1. Avoid the extra account read in `ParallelReader.GetState`

Problem:
`libevm/core/state/parallel_reader.go` currently needs to call `GetAccount()`
inside `GetState()`. In the parallel executor, `BlockState` has already loaded
and cached the relevant account data, so this causes an avoidable extra account
lookup before each storage lookup.

Target:
Make `ParallelReader.GetAccount()` return the account payload with storage root,
then have the parallel storage-read path pass that root directly into
`GetState()`. The hot path should not need to rediscover the root by re-reading
the account, and it should not carry `opts` when the only current parallel
caller always bypasses key transformation.

Plan:
1. Keep `ParallelReader.GetAccount()` as the single place that loads account
   data and ensure its returned `ParallelAccountCache` is treated as the source
   of truth for the storage root (`cache.Data.Root`) in the parallel path.
2. Narrow `ParallelReader.GetState()` so it accepts the storage root explicitly,
   e.g. `GetState(addr, root, slot)` for the parallel read path.
3. Remove `opts` from that parallel storage-read API. `StateDBLastWriterBlockState`
   currently always calls the reader with `SkipStateKeyTransformation()`, so the
   extra option plumbing only obscures the hot path. Callers should pass the
   already-canonical storage slot.
4. Update `StateDBLastWriterBlockState.getOrLoadStorage()` to load the account
   cache first, extract `cache.Data.Root`, and pass it into the narrowed
   `ParallelReader.GetState()` entry point.
5. Keep any broader compatibility wrapper only if another non-parallel caller
   still needs the old signature. If that wrapper remains, it should be a thin
   adapter around the new root-driven helper rather than the other way around.
6. Add tests around repeated storage reads to ensure the warm-account path does
   not trigger an extra account read and that empty / missing roots still return
   zero values correctly.
7. Re-profile the parallel path and compare the storage-read and account-read
   sample counts against the current baseline.

File-by-file breakdown:
- `libevm/core/state/parallel_reader.go`
  - make the parallel storage-read entry point accept `(addr, root, slot)`
    directly
  - remove `opts` from that narrower API and treat the provided slot as already
    canonical
  - if needed, keep a compatibility wrapper that first loads the account and
    transforms the key, but route it through the new root-driven helper
- `libevm/core/state/parallel_reader_test.go`
  - add tests covering repeated storage reads with an already-known root
  - add tests proving the root-driven storage-read helper does not force an
    extra account read
- `graft/coreth/core/parallel/statedb_last_writer_block_state.go`
  - ensure `getOrLoadStorage(...)` first reuses the cached account data already
    loaded by `Exists()` / `Read()`
  - pass `cache.Data.Root` into the reader instead of forcing the reader to
    rediscover it
- `graft/coreth/core/parallel/parallel_state_test.go`
  - add a focused end-to-end regression covering repeated account/storage reads
    through `BlockState`

Sketch:

```go
// libevm/core/state/parallel_reader.go
func (r *ParallelReader) GetState(
    addr common.Address,
    root common.Hash,
    slot common.Hash,
) (common.Hash, error) {
    if root == types.EmptyRootHash {
        return common.Hash{}, nil
    }
    return r.getStorage(addr, root, slot)
}
```

```go
// graft/coreth/core/parallel/statedb_last_writer_block_state.go
account, err := b.getOrLoadAccountCache(addr, workerID)
if err != nil {
    return common.Hash{}, err
}
if account == nil || account.Data == nil {
    return common.Hash{}, nil
}
value, err := reader.GetState(addr, account.Data.Root, slot)
```

Risks / Notes:
The interface should stay narrow. `GetState()` only needs the account address,
storage root, and already-canonical slot for the parallel path. Keeping that
boundary small avoids coupling `BlockState` to unrelated reader internals while
also making the hot path easier to reason about.

### 2. Start prefetching earlier during parallel commit

Problem:
Parallel block validation and commit are slightly slower because the prefetcher
does not begin pulling trie paths until after the speculative changes have been
materialized into `StateDB`. That delays useful I/O overlap.

Target:
Allow `StateDB` to start prefetching during commit preparation, rather than only
after all write-back work is complete.

Plan:
1. Trace the current prefetcher startup point in the block processing / commit
   path and identify the earliest moment when the set of touched accounts/slots
   is stable enough to begin prefetching safely.
2. Define what data can be provided to `StateDB` before finalization:
   written accounts, written storage slots, and any ordering constraints needed
   for deterministic commit semantics.
3. Add a lightweight prefetch-trigger API or hook on `StateDB` / state objects
   that accepts the known write set before full finalization.
4. Call that hook from the parallel path immediately before or during write-back
   once the final written-key set is known.
5. Measure validation + commit time separately to confirm prefetch overlap is
   actually reducing the slower parallel tail, rather than just shifting work.

File-by-file breakdown:
- `graft/coreth/core/blockchain.go`
  - identify and, if needed, factor the current prefetch start/stop points so
    the parallel commit path can trigger prefetch earlier without changing the
    serial path unexpectedly
- `libevm/core/state/statedb.go`
  - add a narrow prefetch-start or preload-for-commit hook that accepts the
    final written account/slot set
  - ensure the hook only seeds canonical prefetch work and does not mutate
    speculative state
- `libevm/core/state/state_object.go`
  - update per-account prefetch integration if state objects need explicit slot
    hints during commit preparation
- `graft/coreth/core/parallel/statedb_last_writer_block_state.go`
  - compute the final touched account/slot set during or just before `WriteBack()`
  - trigger the new `StateDB` prefetch hook before full finalization
- `graft/coreth/core/parallel/parallel_state_test.go`
  - add a correctness test that earlier prefetch does not alter final state
- `tests/microbench/benchmark_test.go`
  - use this for before/after measurement of validation and commit tail latency

Sketch:

```go
// libevm/core/state/statedb.go
type PrefetchTarget struct {
    Address common.Address
    Slots   []common.Hash
}

func (s *StateDB) PrefetchForParallelCommit(targets []PrefetchTarget) {
    if s.prefetcher == nil {
        return
    }
    for _, target := range targets {
        obj := s.getStateObject(target.Address)
        if obj == nil {
            continue
        }
        obj.prefetchSlots(target.Slots)
    }
}
```

```go
// graft/coreth/core/parallel/statedb_last_writer_block_state.go
if err := b.preloadCanonicalState(); err != nil {
    return err
}
b.statedb.PrefetchForParallelCommit(b.buildPrefetchTargets())
```

Risks / Notes:
Prefetch must not observe partially reverted speculative state. The trigger
should only use the committed write set, not per-worker transient views.

### 3. Preload `StateDB` caches during `WriteBack`, starting with written accounts

Problem:
During `WriteBack()`, `StateDB` often re-queries the trie for original values
while applying changes. Those values are already present in `BlockState`'s
shared caches, so we pay duplicate read costs on the commit path.

Target:
Populate `StateDB`'s account/storage caches from `BlockState` before applying
writes. Start with the smallest high-value scope: only preload accounts that are
actually written in the block.

Plan:
1. Identify which `StateDB` reads during `WriteBack()` and later commit are most
   often redundant with data already held in `BlockState`'s account/storage
   caches.
2. Reintroduce preloading carefully, but restrict the initial scope to accounts
   that are written to in the block. Do not preload untouched accounts.
3. Build a compact written-account collection during speculative execution or
   while aggregating the final write set, avoiding a full `sync.Map.Range()` over
   all cached entries when possible.
4. For each written account, construct a minimal preload payload from the shared
   cache:
   account body plus any already-known storage slots that are likely to be read
   again during apply/commit.
5. Feed those payloads into `StateDB.PreloadParallelAccount()` or a narrower
   preload helper designed specifically for the write-back path.
6. Benchmark the new preload logic against the previously removed preload
   implementation, with attention to:
   account-read reductions,
   commit/validation tail latency,
   additional allocation / map-iteration overhead.
7. If written-account preloading is a win, evaluate a second phase that preloads
   only written slots within those written accounts.

File-by-file breakdown:
- `graft/coreth/core/parallel/statedb_last_writer_block_state.go`
  - collect written accounts explicitly while applying tx write sets, instead of
    discovering them later with broad map iteration
  - build a compact preload list from the shared caches before `WriteBack()`
  - restrict the first version to accounts that appear in the final write set
- `libevm/core/state/statedb.go`
  - narrow or tune `PreloadParallelAccount()` / `PreloadParallelAccounts()` so
    they accept only the data needed for write-back reuse
  - avoid extra allocations when preloading committed cache state
- `libevm/core/state/parallel_reader.go`
  - if needed, expose cache-friendly account/storage data in a shape that can be
    handed directly to `StateDB` preload without another conversion pass
- `libevm/core/state/parallel_reader_test.go`
  - add tests covering the account/storage preload handoff
- `graft/coreth/core/parallel/parallel_state_test.go`
  - add tests proving preloaded canonical cache data does not change write-back
    semantics
- `tests/microbench/benchmark_test.go`
  - use as the main measurement point for validation/commit improvements

Sketch:

```go
// graft/coreth/core/parallel/statedb_last_writer_block_state.go
type StateDBLastWriterBlockState struct {
    // ...
    writtenAccounts sync.Map // map[common.Address]struct{}
}

func (b *StateDBLastWriterBlockState) markWrittenAccount(addr common.Address) {
    b.writtenAccounts.Store(addr, struct{}{})
}
```

```go
// graft/coreth/core/parallel/statedb_last_writer_block_state.go
func (b *StateDBLastWriterBlockState) preloadCanonicalState() error {
    var caches []*state.ParallelAccountCache
    b.writtenAccounts.Range(func(k, _ any) bool {
        addr := k.(common.Address)
        cache, ok := b.loadAccountCache(addr)
        if ok && cache != nil {
            caches = append(caches, cache)
        }
        return true
    })
    return b.statedb.PreloadParallelAccountsSlice(caches)
}
```

```go
// libevm/core/state/statedb.go
func (s *StateDB) PreloadParallelAccountsSlice(caches []*ParallelAccountCache) error {
    for _, cache := range caches {
        if err := s.PreloadParallelAccount(cache); err != nil {
            return err
        }
    }
    return nil
}
```

Risks / Notes:
The previous preload attempt was slower overall, so the new design must stay
strictly selective. The first version should optimize for fewer accounts and
less iteration, not for completeness.

### 4. Stop cloning account code in the parallel write path

Problem:
Account code updates are whole-value replacements, not partial writes. The
parallel state path currently clones code bytes defensively in places such as
`StateObjectValue` construction and rollback handling, and that copying shows up
as non-trivial overhead.

Target:
Treat account code as immutable replacement data in the parallel path and avoid
cloning it unless a caller is about to mutate the slice in place.

Plan:
1. Trace the current code-byte cloning path in:
   `graft/coreth/core/parallel/parallel_state_types.go`,
   `graft/coreth/core/parallel/txn_state.go`,
   and any related undo-journal helpers.
2. Confirm the ownership model for code slices produced by the EVM and stored in
   tx-local state:
   once written, they should be treated as immutable replacement values.
3. Change the balance/code/value helper layer so `NewCodeValue(...)` and related
   rollback/journal paths stop cloning code bytes eagerly.
4. Keep cloning only at true trust boundaries if needed, for example if a slice
   originates from a mutable shared buffer that may be reused by the caller.
5. Update tests to ensure:
   code writes still survive snapshot/revert correctly,
   code is still restored correctly after rollback,
   and no unexpected aliasing bugs appear in tx-local state.
6. Re-profile allocation and GC costs to confirm the code-copy removal produces
   a measurable improvement.

File-by-file breakdown:
- `graft/coreth/core/parallel/parallel_state_types.go`
  - stop cloning code bytes eagerly in `NewCodeValue(...)`
  - keep cloning only on read APIs if ownership isolation is still required
- `graft/coreth/core/parallel/txn_state.go`
  - make sure code-write journaling does not introduce a second defensive clone
- `graft/coreth/core/parallel/delta_txn_state.go`
  - verify the balance-delta wrapper does not reintroduce code copying
- `graft/coreth/core/parallel/txn_state_test.go`
  - add snapshot/revert tests for code writes under the new ownership model
- `graft/coreth/core/parallel/parallel_state_test.go`
  - add a block-level regression proving code write-back remains correct

Sketch:

```go
// BEFORE
func NewCodeValue(value []byte) StateObjectValue {
    return StateObjectValue{code: cloneBytes(value)}
}

// AFTER
func NewCodeValue(value []byte) StateObjectValue {
    return StateObjectValue{code: value}
}
```

```go
// optional: keep read-side ownership isolation only if needed
func (v StateObjectValue) Code() ([]byte, bool) {
    if v.code == nil {
        return nil, false
    }
    return cloneBytes(v.code), true
}
```

Risks / Notes:
This optimization depends on preserving immutability-by-convention for code
slices after they enter the parallel write set. If any caller mutates code
buffers after `SetCode`, this change would expose aliasing bugs.

### 5. Reduce avoidable object creation and copying across the parallel path

Problem:
More broadly, the current parallel path allocates and copies aggressively across
tx-local state, shared block state, undo journaling, cache handoff, and commit
materialization. That allocation rate is putting noticeable pressure on the Go
garbage collector and is showing up in profiling as GC time and allocator cost.

Profile notes:
- `parallel.prof`: `runtime.newobject` cumulative time is about `0.69s / 16.28s`
- `serial.prof`: `runtime.newobject` cumulative time is about `0.31s / 12.90s`
- The extra allocation cost is therefore real and materially worse on the
  parallel path.
- The hottest `newobject` call chains run through:
  `graft/coreth/core/state_processor_blockexecutor_driver.go`,
  `graft/coreth/core/parallel/txn_state.go`,
  `graft/coreth/core/parallel/parallel_state_types.go`,
  and `graft/coreth/core/parallel/statedb_last_writer_block_state.go`.
- Since this is from CPU profiles, these call chains identify allocation-heavy
  code paths, not exact object counts. Use them to prioritize safe fixes first.

Target:
Systematically remove avoidable allocations and copies from the hot parallel
execution path, especially in `TxnState`, `DeltaTxnState`,
`StateDBLastWriterBlockState`, and related libevm state helpers.

Plan:
1. Remove the safest parallel-only allocations first:
   code cloning in `parallel_state_types.go`,
   speculative receipt/log materialization in
   `state_processor_blockexecutor_driver.go`,
   and eager container allocation in `TxnState`.
2. After each small change, re-profile with the same microbenchmark and compare
   `runtime.newobject`, `runtime.mallocgc`, and GC-worker time against both the
   current parallel result and `serial.prof`.
3. Only after the easy wins land, evaluate broader data-structure changes such
   as replacing `sync.Map`-based caches or specializing undo records further.
4. Keep defensive copies at correctness boundaries unless the ownership model is
   explicitly narrowed and covered by tests.
5. Add narrow regression tests wherever an optimization changes ownership,
   lifecycle, or rollback semantics.

File-by-file breakdown:
- `graft/coreth/core/parallel/txn_state.go`
  - lazily allocate `preimage`, `accessList`, and `transient` only when a tx
    actually uses them
  - consider adding reset/clear helpers so `Prepare(...)` can reuse existing
    access-list and transient-storage objects instead of allocating new ones
  - keep `Preimages()` defensive copies for now unless the caller contract is
    narrowed explicitly
- `graft/coreth/core/parallel/delta_txn_state.go`
  - only revisit if profiling still points here after the easier wins, since
    balance/value aliasing is more correctness-sensitive than code/log changes
- `graft/coreth/core/parallel/parallel_state_types.go`
  - remove internal code-byte cloning in `NewCodeValue(...)`
  - keep cloning only on public read boundaries if ownership isolation is still
    needed there
  - postpone balance/value clone changes until after a stricter aliasing audit
- `graft/coreth/core/parallel/statedb_last_writer_block_state.go`
  - treat `sync.Map` / `atomic.Pointer` wrapper churn as a second-pass target
  - revisit only after the easier speculative-execution allocations are fixed
  - compare against `serial.prof` before changing cache data structures
- `graft/coreth/core/state_processor_blockexecutor_driver.go`
  - defer speculative `Receipt` construction until commit/finalization
  - stop copying logs via `txState.GetLogs(...)` on the speculative path if the
    executor can instead keep tx-local data in a cheaper intermediate form
  - keep final receipt construction unchanged once the tx is known to commit
- `libevm/core/state/parallel_reader.go`
  - not a primary `newobject` target from the current profiles; revisit after
    the other hot parallel wrappers are reduced
- `graft/coreth/core/parallel/txn_state_test.go`
  - add regression tests for code ownership, lazy-init paths, and reuse/reset
    behavior in snapshot/revert flows
- `graft/coreth/core/parallel/parallel_state_test.go`
  - add integration regressions only if shared cache or write-back structures
    are changed in a later pass
- `tests/microbench/benchmark_test.go`
  - use as the end-to-end check after each small batch of allocation changes
  - keep `parallel.prof` and `serial.prof` as the comparison pair for progress

Sketch:

```go
// graft/coreth/core/parallel/parallel_state_types.go
// BEFORE
func NewCodeValue(value []byte) StateObjectValue {
    return StateObjectValue{code: cloneBytes(value)}
}

// AFTER
func NewCodeValue(value []byte) StateObjectValue {
    return StateObjectValue{code: value}
}
```

```go
// graft/coreth/core/state_processor_blockexecutor_driver.go
// BEFORE
executionData.receipt = &types.Receipt{...}
executionData.logs = txState.GetLogs(blockNumber, blockHash)

// AFTER
executionData.gasUsed = result.UsedGas
executionData.status = receiptStatus
executionData.logs = nil // materialize only at commit time
}
```

```go
// graft/coreth/core/parallel/txn_state.go
func NewTxnState(...) *TxnState {
    return &TxnState{
        base:     base,
        txHash:   txHash,
        txIndex:  txIndex,
        workerID: workerID,
        nonce:    nonce,
        writeSet: NewTxWriteSet(),
        readSet:  NewTxReadSet(),
        // preimage/accessList/transient allocated lazily
    }
}
```

```go
// graft/coreth/core/parallel/txn_state.go
func (t *TxnState) AddPreimage(hash common.Hash, preimage []byte) {
    if t.preimage == nil {
        t.preimage = make(map[common.Hash][]byte)
    }
    ...
}
```

Risks / Notes:
Safe first targets from the current profiles:
- remove code cloning on internal parallel paths
- defer speculative receipt/log construction
- lazy-init and reuse `TxnState` containers where semantics stay unchanged

Second-pass targets only after re-profiling:
- replace `sync.Map` / `atomic.Pointer` cache wrappers
- specialize undo records further
- reduce balance/value cloning after a dedicated aliasing audit

Do not optimize away defensive copies blindly. Some of them are correctness
boundaries, especially for balances, preimages, and external read APIs.

## Recommended Order

1. Remove the extra account read in `ParallelReader.GetState`.
2. Reintroduce selective `StateDB` cache preload for written accounts only.
3. Stop cloning account code in the parallel write path.
4. Reduce avoidable object creation and copying across the parallel path.
5. Start prefetching earlier during the parallel commit path.

Reasoning:
1. The `GetState` extra-read issue is the narrowest, easiest-to-measure fix.
2. Selective preload can reduce duplicate commit-path reads once the shared-cache
   interfaces are cleaner.
3. Removing code cloning is a localized allocation win with relatively low
   surface area compared with the commit-timing changes.
4. The broader allocation review should follow the first specific low-risk
   allocation win, so it can reuse what we learn while still staying measurable.
5. Earlier prefetching depends more on commit-path structure and is slightly more
   timing-sensitive, so it should come after the simpler cache-path cleanup.
