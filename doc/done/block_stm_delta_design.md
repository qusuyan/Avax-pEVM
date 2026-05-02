# BlockSTM with DeltaTxnState Design

## Status

Implemented. Extends `doc/done/block_stm_design.md` to support `DeltaTxnState`,
removing the absolute-only restriction that was the explicit non-goal of the
first BlockSTM implementation.

The block-state layer is the only place that needs to change. The scheduler,
executor, and validation flow remain identical.

## Goal

Allow BlockSTM to execute a block whose transactions emit
`BalanceWriteDelta` entries (Add/Sub balance) as well as `BalanceWriteSet`
entries (SetBalance, lifecycle resets). The aggregation rules already used
by the deterministic MVCC executor's `appendMergedBalance` and the
last-writer-wins state's `storeMergedBalanceLWW` apply unchanged at the
write-set level; the new work is per-key history aggregation across multiple
incarnations of multiple transactions.

## Non-Goals

- Delta support for non-balance fields. The codebase only encodes deltas for
  balance.
- A new scheduler. The existing four-state scheduler (Ready / Executing /
  Executed / Aborting) drives correctness for both Set and Delta paths.
- Per-worker gas admission, deterministic gas-clock scheduling, the Aptos
  Rust bridge — same non-goals as the absolute-only baseline.

## Correctness Argument

Three things change at the block state when delta entries are allowed:

1. `Record` no longer panics on `BalanceWriteDelta`. It accepts deltas as
   first-class entries in the per-key history.
2. `Read(BalanceKey)` aggregates the per-key history backward from the
   reader's transaction index, folding `Set` and `Delta` entries together,
   and resolves the result against the baseline `StateDB` balance if the
   accumulator ends in a `Delta`. Always returns a fully-resolved `Set`
   value so callers (`BaseTxnState`, `DeltaTxnState`) need no changes.
3. `ValidateReadSetAt` is extended for balance reads: in addition to
   matching the recorded `latest contributing version`, it also re-resolves
   the aggregated value and compares against the value the original reader
   captured. Without the value check, an earlier predecessor publishing a
   new delta below the recorded latest version would silently change the
   visible balance (the `latest version` field is insensitive to
   inserted-below entries).

The value-comparison fallback is the key correctness fix that the
parallel-exec Rust reference does not implement; under BlockSTM's
re-execution model, predecessors can publish new entries after successors
have already validated, so version-only validation is insufficient when
deltas commute below the recorded latest. With the value check, any change
to the aggregated balance triggers a successor re-execution.

For non-balance keys the version-only validation remains correct because
those keys never aggregate — every entry is a complete absolute Set.

## Aggregation Algorithm

Given a per-key history `entries[]` sorted by `txIndex`, and a reader at
transaction `t`:

1. Walk entries with `txIndex < t` in increasing order.
2. Maintain an accumulator that starts as `nil` (no contribution yet) and a
   pending estimate dependency that starts as `none`.
3. For each entry `e` in the walk:
   - If `e` is `Estimate`, record the dependency as `e.txIndex`. Continue
     walking — a later `Set` in the same walk will clear the dep (the Set
     fully determines the value at that point and makes earlier estimates
     irrelevant).
   - If `e` is `Version(Set(v))`, replace the accumulator with `Set(v)` AND
     clear any pending estimate dep.
   - If `e` is `Version(Delta(d))`, compose the accumulator with `Delta(d)`
     via `mergeBalanceWrites`. When two opposing deltas exactly cancel,
     `mergeBalanceWrites` returns `(nil, false)`; the aggregator keeps the
     accumulator at `Delta(+0)` rather than dropping it to `nil`, so the
     post-walk Delta branch resolves against baseline (the sequential
     reference's net effect is "no change").
4. After the walk:
   - If a (non-cleared) estimate dependency is recorded, return
     `&ErrEstimateDependency{BlockingTx: dep}` from `BlockState.Read`. The
     calling `BaseTxnState` catches the error in `recordEstimateDep` and
     stores the dep on its `pendingDep` field; the executor consumes it via
     `txState.TakePendingDep()` after `executeTx` returns and re-drives the
     transaction once the blocker publishes.
   - If the accumulator is `Set(v)`, return `(v, latest contributing
     version)`.
   - Otherwise the accumulator is `Delta(d)`. Resolve it against the
     baseline `StateDB` balance, return `(baseline + d, latest contributing
     version)`.
   - If no concrete entries contributed (accumulator stayed `nil`), fall
     back to baseline at `COMMITTED_VERSION`.

`latest contributing version` is the version of the highest `txIndex < t`
concrete entry encountered. If no concrete entries existed, the version is
`COMMITTED_VERSION` and the aggregator is `Set(baseline)`.

This mirrors `parallel-exec/src/version_store/multi_version.rs::get` with
two additions: (a) the baseline lookup happens against
`StateDB.GetBalance`, not a separate dummy store, and (b) the resolved
Set value is exposed through the existing `VersionedValue` shape so the
caller path is unchanged.

## Validation

Reads are recorded into `TxReadSet` exactly as before — the resolved
`Set(v)` is stored in `readSet.balance.Value`, the latest contributing
version in `readSet.balance.Version`.

`validateReadSetAt` for balance keys now performs both checks:

1. Re-resolve the current aggregated value at the validating tx index.
   - If the walk encounters an `Estimate` (and no later `Set` clears it),
     validation fails (value unresolvable; tx must be re-executed once the
     predecessor publishes a concrete incarnation).
2. Compare both the resolved current value and the latest contributing
   version against the recorded ones. Either mismatch fails validation.

The version comparison alone is insufficient because deltas commute: an
earlier `txIndex` publishing a new delta does not change the latest
contributing version but does change the aggregated value. The value
comparison closes that gap.

The Rust reference closes this gap differently — by cascade-incrementing
the incarnation of all later `Inc` entries when a new entry is inserted
beneath them in `apply_write_set`. We chose value-comparison because it
keeps `upsert` strictly local (no walk-and-mutate over later entries) and
because it correctly handles the exact-cancel case where deltas net to
zero and the version-only check is fundamentally ambiguous.

For non-balance keys, validation is unchanged (version comparison only).

## Finalization

`WriteBack` for balance:

1. Walk the per-key history in `txIndex` order, folding entries via
   `mergeBalanceWrites`. A `Set` entry resets the accumulator to that Set;
   subsequent `Delta` entries accumulate on top.
2. If the final accumulator is `Set(v)`, write `v` to `StateDB.SetBalance`.
3. If the final accumulator is `Delta(d)`, resolve `d` against
   `StateDB.GetBalance(addr)` (already loaded by `preloadWrittenAccounts`)
   and write the resolved Set.
4. As before: skip the field write if the final lifecycle entry is a
   destruct that post-dates the latest balance entry.

`HasEstimates` is unchanged — any leftover Estimate (Set or Delta) still
fails finalization.

## API Changes

### Block state

- Remove the `assertAbsoluteWriteSet` panic from `Record`. `Record` now
  accepts both Set and Delta balance entries.
- Add an internal helper `aggregateBalanceBefore(account, txIndex,
  baselineGetter)` that returns the aggregated
  `(resolved, latestVersion, estimateTx, hasAny, err)` tuple.
- `Read(BalanceKey)` calls the helper. On a non-cleared estimate it returns
  `&ErrEstimateDependency{BlockingTx: txIndex}`; otherwise it returns a
  fully-resolved `Set` `VersionedValue` so callers (`BaseTxnState`,
  `DeltaTxnState`) need no awareness of the underlying delta encoding.
- `ValidateReadSetAt` for balance keys performs both version and value
  comparison via the helper.
- `WriteBack` for balance uses `mergeBalanceWrites` over the full history
  with baseline resolution at the end. Net-zero histories skip the write
  (baseline preserved); mixed Set/Delta sequences resolve to the correct
  sequential outcome.

### TxnState

- `BaseTxnState` adds a `pendingDep int` field (default `-1`, reset on
  `Reset`). The dep flows through the existing read API rather than via
  shared block-state state: `readFromBase` and `Exist` catch
  `*ErrEstimateDependency` from the BlockState calls in
  `recordEstimateDep`, store it on the txState, and fall through to
  default values exactly as before.
- `TakePendingDep() (int, bool)` exposes the dep to the executor.
- This keeps the BlockState free of any scheduling state and matches the
  Rust reference's "result-typed read" pattern as closely as Go's
  StateDB-shaped API allows.

### Executor

- Drop the `isBaseTxnStateFactory` rejection. Both
  `NewParallelBaseTxnState` and `NewParallelDeltaTxnState` are accepted.
- The unified `RuntimeBuilder.NewBlockSTMRuntime` honors the caller's
  `TxnStateFactory`. (Earlier drafts of this file mentioned a second
  constructor — the unified path is what we shipped.)
- The `blockSTMTxAccessor` interface adds `TakePendingDep() (int, bool)`.
  `runExecuteTask` checks it after `executeTx` returns; on a hit it drops
  the speculative attempt and registers the dep with the scheduler via
  `addDependency`.

The BlockSTM scheduler and worker loop are otherwise unchanged.

### Configuration

- Microbench: add a `block-stm_delta_w{n}` case to the executor matrix and
  to the `repack_e2e_test.go` scenarios.
- Reexecution: add a `parallel-block-stm-delta` predefined config alongside
  the existing `parallel-block-stm-base`.
- `scripts/reexec_bench.sh`: include `firewood+parallel-block-stm-delta` in
  the default `TEST_CONFIGS` list.

## Test Plan

Block-state unit tests (all in
`graft/coreth/core/parallel/statedb_block_stm_block_state_test.go`):

- Aggregation across mixed Set/Delta entries (Set acts as terminator)
- Aggregation produces correct value when only Deltas exist (resolves
  against baseline)
- **Aggregation resolves to baseline when opposing deltas exactly cancel**
  (regression for the Set(0) short-circuit bug)
- Estimate dependency through the middle of a delta chain blocks the read
- Validation passes when the chain is unchanged
- Validation fails when an earlier predecessor inserts a new Delta below
  the recorded latest version (the version-only-bug regression test)
- Validation fails when a Set is inserted between the latest Delta and the
  validating tx
- Finalization aggregates Delta-only history against baseline
- Finalization handles a Set-then-Delta-then-Set-then-Delta sequence
  correctly
- Finalization continues to reject any remaining Estimate
- Set after Estimate clears the estimate dependency
- Bare CreateAccount after SetBalance preserves balance (libevm parity
  regression)

Executor integration tests (`block_stm_executor_test.go`):

- Concurrent Add/Sub on the same account converges to the same final
  balance as the sequential reference (high-conflict workload)
- Mixed Set + Add/Sub workload produces the same state root as the
  sequential reference
- Re-executions caused by delta value mismatches eventually converge

Equivalence tests:

- `TestBlockSTMDeltaExecutorMatchesSequentialReference` runs the BlockSTM
  delta variant against the sequential reference under `-race` and
  multiple counts.

## Open Questions

- Should the read set carry the FULL contributing chain instead of just
  `(value, latest version)` so we can detect "structurally different but
  numerically equal" chains? The current implementation accepts that two
  structurally different aggregations producing the same value are treated
  as validation passes — which is semantically correct for balance reads
  because the visible value is what the EVM consumed, not the chain shape.
- Should `Read` return a `Delta` accumulator when no Set terminator was
  found and the baseline is unknown (e.g., a future workload that defers
  baseline resolution)? Today the baseline lookup is cheap and synchronous,
  so the implementation always resolves before returning.

## Known Limitations / Follow-ups

- `aggregateBalanceBefore` holds the per-account balance RWMutex across
  the baseline-getter call. The baseline getter hits the
  `stateReaderCache` which can do real DB I/O on a cold account. This
  serializes concurrent readers/writers of the same account during cold
  baseline loads. Pure performance, no correctness issue. Mitigation:
  snapshot the entries slice under RLock then drop the lock before
  resolving. Not yet done.
- BlockSTM's parallel-validation cascade dominates at small block sizes
  (≤300 tx, 4 workers): even when the delta path eliminates universal
  cross-cutting writes (the coinbase fee fix), the per-block scheduling
  overhead means BlockSTM-delta is ~10–15% slower than `sequential-validate`
  on low-contention workloads and only wins on hot-key workloads. See
  `tests/microbench/experiment-20260502-010937-27b09e91/` for the matrix.
  Larger blocks and more workers are expected to widen the BlockSTM
  advantage; future work.
