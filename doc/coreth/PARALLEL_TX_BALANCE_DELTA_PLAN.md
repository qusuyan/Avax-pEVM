# Parallel Tx Balance Delta Plan

Last updated: 2026-03-11

## Location

This note now lives under `doc/coreth/`. The related implementation is
primarily in:

- `graft/coreth/core/parallel/parallel_state_types.go`
- `graft/coreth/core/parallel/txn_state.go`
- `graft/coreth/core/parallel/delta_txn_state.go`
- `graft/coreth/core/parallel/statedb_last_writer_block_state.go`
- `graft/coreth/core/parallel/block_state.go`

This document is the design context for the balance-write strategy layered on
top of the current parallel transaction state implementation.

## Goal

Reduce avoidable balance conflicts by recording relative balance mutations in the tx-local write set instead of eagerly materializing final absolute balances during speculative execution.

Example:

- baseline: `balance(A) = 5`
- tx executes `AddBalance(A, 10)`
- current tx-local write: `Balance(A) -> set(15)`
- proposed tx-local write: `Balance(A) -> delta(+10)`

The corresponding debit case is:

- `SubBalance(A, 3)` -> `Balance(A) -> delta(-3)`

This is intended to reduce artificial conflicts. It does not attempt to eliminate real balance dependencies.

## Current Baseline

The relevant implementation points today are:

1. [`parallel_state_types.go`](/users/squ27/avax/Avax-pEVM/graft/coreth/core/parallel/parallel_state_types.go)
   - `TxWriteSet` stores all object mutations in `writes map[StateObjectKey]StateObjectValue`
   - `StateObjectValue.balance` is an absolute `*uint256.Int`
   - `CreateAccount` clears non-balance writes for the address
   - `DestructAccount` forces `BalanceKey(addr)` to absolute zero
   - `Clone()` deep-copies the write set for snapshot/revert
2. [`txn_state.go`](/users/squ27/avax/Avax-pEVM/graft/coreth/core/parallel/txn_state.go)
   - `AddBalance` and `SubBalance` both call `GetBalance`, compute a final value, then call `SetBalance`
   - `GetBalance` currently relies on generic `read(BalanceKey(addr))`
   - `read(...)` checks `writeSet.Get(key)` first, otherwise falls through to `readFromBase(...)`
   - `readFromBase(...)` records object versions in the `TxReadSet`
   - snapshots clone the entire `TxWriteSet`
3. [`statedb_last_writer_block_state.go`](/users/squ27/avax/Avax-pEVM/graft/coreth/core/parallel/statedb_last_writer_block_state.go)
   - `ApplyWriteSet(...)` treats balance writes like any other last-writer-wins object value
   - `Read(BalanceKey(addr), ...)` always returns an absolute balance value
   - `WriteBack()` expects the canonical overlay to contain absolute balances
4. [`block_state.go`](/users/squ27/avax/Avax-pEVM/graft/coreth/core/parallel/block_state.go)
   - `SequentialBlockState.ApplyWriteSet(...)` also assumes balance writes are absolute

The avoidable conflict comes from the current `AddBalance/SubBalance -> GetBalance -> SetBalance` pattern:

1. a speculative tx records a base balance read even when the operation is semantically only additive
2. the tx-local write becomes stale as soon as another tx changes the same balance
3. validation reruns a tx even in cases where ordered commit could have applied both changes deterministically

## Selected Integration Strategy

The delta implementation should not mutate `TxnState` in place as the only behavior.

Instead, introduce a new wrapper type around the current `TxnState`, for example:

```go
type DeltaTxnState struct {
    *TxnState
}
```

The reasons for making this a separate type are:

1. most `vm.StateDB` methods are unrelated to balance-write strategy and can fall back to the existing `TxnState`
2. strategy switching becomes trivial in tests and benchmarks
3. the existing `TxnState` remains available as the absolute-balance reference behavior
4. the implementation risk is lower because the delta logic is isolated to balance-specific overrides

The intended override surface is small:

1. `SetBalance`
2. `AddBalance`
3. `SubBalance`
4. `GetBalance`
5. any balance-specific snapshot helper if the wrapper needs one

Everything else should delegate to the embedded `TxnState` unless a balance-specific interaction requires different behavior.

## Design Constraint From The Existing Code

The existing implementation is already structured around:

1. one generic `writes map[StateObjectKey]StateObjectValue`
2. one generic `writeSet.Get(...)` fast path in `TxnState.read(...)`
3. generic `Entries()` iteration in both block-state implementations
4. snapshot cloning through `cloneStateObjectValue(...)`

Because of that, the lowest-friction design is:

1. keep balance writes under `BalanceKey(addr)` inside `writes`
2. extend the balance portion of `StateObjectValue` to represent either:
   - absolute set
   - relative delta
3. allow the delta wrapper to collapse delta writes to absolute sets when it needs to expose an observed balance
4. allow canonical block-state overlay balance entries to also remain operational until read or final writeback

This is preferable to introducing a second balance-specific side table on `TxWriteSet`, because the side-table approach would force broader changes in:

1. `TxnState.read(...)`
2. `TxWriteSet.Get(...)`
3. `TxWriteSet.Clone()`
4. lifecycle cleanup in `CreateAccount` / `DestructAccount`
5. both `StateDBLastWriterBlockState` and `SequentialBlockState`

## Selected Data Model

The balance field of `StateObjectValue` should become an operation rather than a plain value.

One concrete shape:

```go
type BalanceWriteKind uint8

const (
    BalanceWriteSet BalanceWriteKind = iota + 1
    BalanceWriteDelta
)

type BalanceDelta struct {
    Negative bool
    Amount   *uint256.Int
}

type BalanceWrite struct {
    Kind  BalanceWriteKind
    Set   *uint256.Int
    Delta BalanceDelta
}

type StateObjectValue struct {
    balance  *BalanceWrite
    nonce    *uint64
    codeHash *common.Hash
    code     []byte
    storage  *common.Hash
    extra    *types.StateAccountExtra
}
```

Recommended helpers:

```go
func NewBalanceSetValue(value *uint256.Int) StateObjectValue
func NewBalanceDeltaValue(negative bool, amount *uint256.Int) StateObjectValue
func (v StateObjectValue) BalanceWrite() (*BalanceWrite, bool)
func (v StateObjectValue) ResolveBalance(base *uint256.Int) (*uint256.Int, bool)
```

Important rule:

1. block-state `Read(BalanceKey(...))` should still return absolute balances to callers
2. delta semantics may persist in tx-local state and canonical overlay state until a read or final materialization forces resolution
3. once the wrapper resolves a delta-backed balance via `GetBalance`, the tx-local write may be rewritten to an absolute `set(...)`

That keeps the public read model simple while preserving additive commutativity deeper into the pipeline.

## TxWriteSet Rules

### `SetBalance`

`SetBalance(addr, value)` should store:

- `BalanceKey(addr) -> set(value)`

This remains an overwrite and should discard any prior delta for that address in the same tx.

### `AddBalance`

`AddBalance(addr, amount)` should:

1. no-op on `nil` or zero amount
2. avoid calling `GetBalance`
3. merge into the existing balance entry for the address

Merge rules inside one tx:

1. existing `set(x)` + `delta(+d)` -> `set(x + d)`
2. existing `set(x)` + `delta(-d)` -> `set(x - d)`
3. existing `delta(+a)` + `delta(+b)` -> `delta(+(a+b))`
4. existing `delta(+a)` + `delta(-b)` -> net delta

The concrete delta representation can be either:

1. `Negative + Amount`
2. separate add/sub helpers over one signed representation
3. a signed 256-bit integer if that simplifies implementation

There is no strong design requirement here as long as cloning and arithmetic stay unambiguous.

### `SubBalance`

`SubBalance(addr, amount)` follows the same rules but contributes a negative delta.

This is important because many call sites already perform an earlier explicit balance check. `SubBalance` itself should not force an extra balance dependency when the caller already established correctness.

### `CreateAccount`

The current `CreateAccount` behavior should stay mostly unchanged:

1. keep lifecycle tracking in `accountLifecycleChanges`
2. clear non-balance writes for the address
3. preserve the balance entry

That existing behavior is still correct with deltas:

1. if the tx created the account and then applied a delta, the balance entry should survive
2. `GetBalance` will resolve that against the post-create base image

### `DestructAccount`

`DestructAccount` should continue to dominate any prior balance delta.

Required behavior:

1. clear any prior balance delta for the address
2. replace it with an absolute zero balance write
3. preserve the existing lifecycle state transitions

The current code already forces an absolute zero write. The delta-aware version should keep that outcome, but make the overwrite behavior explicit.

## Delta Wrapper Changes

The balance-delta strategy should live in the new wrapper type, not directly in the base `TxnState`.

Example shape:

```go
type DeltaTxnState struct {
    *TxnState
}
```

### 1. `SetBalance`

Change from:

- `write(BalanceKey(addr), NewBalanceValue(value))`

to:

- `write(BalanceKey(addr), NewBalanceSetValue(value))`

This override should store the absolute balance op directly in the embedded `TxnState.writeSet`.

### 2. `AddBalance` / `SubBalance`

These methods should stop calling `GetBalance`.

Instead they should:

1. ensure the account exists or is created via the normal `write(...)` path
2. merge a delta into the tx-local balance entry
3. mark `writeSetDirty = true`

This is the core change that removes the artificial read dependency.

### 3. `GetBalance`

`GetBalance` should stop assuming that `read(BalanceKey(addr))` returns an absolute value from the tx-local write set.

Selected rule: `GetBalance` should resolve a delta-backed balance into an absolute `set(...)` and write that result back into the tx-local write set.

Preferred implementation:

1. check existence with current semantics
2. inspect `writeSet.Get(BalanceKey(addr))`
3. if it contains `set(x)`, return `x`
4. if it contains `delta(d)`:
   - read base balance via `readFromBase(BalanceKey(addr))`
   - resolve `base + d`
   - rewrite the local entry as `set(base + d)`
   - return the resolved absolute balance
5. otherwise fall back to generic base read and optionally normalize that read into `set(base)` only if needed later by the implementation

Why resolve on `GetBalance`:

1. once the tx has observed the balance, the optimization benefit from keeping a delta for that address is largely gone
2. subsequent reads become cheap and deterministic inside the tx
3. it matches normal read-your-writes expectations without repeatedly recomputing `base + delta`
4. it avoids needing special handling for repeated balance reads after the first one

The cost is acceptable:

1. `GetBalance` now intentionally introduces a real read dependency
2. that is correct because the tx has semantically observed the balance

### 4. `read(...)`

Generic `read(...)` can remain mostly unchanged:

1. `writeSet.Get(key)` should still short-circuit for non-balance keys
2. for `BalanceKey`, the delta wrapper should use its own `GetBalance`

No extra audit is required here because `read(BalanceKey(...))` is private to `txn_state.go` and the balance path is effectively controlled by `GetBalance`.

### 5. Snapshot / Revert

Because `TxnState.Snapshot()` stores `writeSet.Clone()`, the following helpers must become delta-aware:

1. `cloneStateObjectValue(...)`
2. any balance accessor / constructor used by `Clone()`

Snapshot requirements:

1. preserve whether a balance entry is `set` or `delta`
2. preserve coalesced net deltas exactly
3. keep `RevertToSnapshot(...)` behavior unchanged apart from the richer balance representation

The wrapper should reuse the existing snapshot/revert pipeline from `TxnState`; it should not introduce a second snapshot mechanism.

## BlockState Changes

### Selected Direction

Allow `StateDBLastWriterBlockState` canonical balance entries to remain operational (`set` or `delta`) until either:

1. a later transaction reads the balance through `BlockState.Read(BalanceKey(...))`, or
2. final materialization happens in `WriteBack()`

That means:

1. `ApplyWriteSet(...)` should merge balance operations without eagerly collapsing deltas
2. `Read(BalanceKey(...))` becomes the place where block-state balance ops are resolved to absolute values for readers
3. `WriteBack()` becomes the final materialization point into `StateDB`

### `StateDBLastWriterBlockState.ApplyWriteSet(...)`

When iterating `ws.Entries()`:

1. keep lifecycle handling first, exactly as today
2. for a balance entry:
   - if it is `set(x)`, store `set(x)`
   - if it is `delta(d)`, merge it with any existing canonical balance op for that address without forcing resolution

In practice there will be two kinds of balance writes reaching `ApplyWriteSet(...)`:

1. balances already normalized to `set(...)` because `GetBalance` was called
2. unresolved deltas from write-only additive paths

Canonical merge rules should be:

1. existing `set(x)` + incoming `delta(d)` -> `set(x+d)`
2. existing `delta(d1)` + incoming `delta(d2)` -> merged delta
3. existing `delta(d)` + incoming `set(x)` -> `set(x)`
4. no prior canonical balance entry + incoming `delta(d)` -> store `delta(d)` as-is
5. no prior canonical balance entry + incoming `set(x)` -> store `set(x)`

This does not require a baseline read during ordered commit. It preserves unresolved additive ops until a later canonical read or final `WriteBack()`.

### Why Preserve Deltas In Canonical Overlay

Preserving deltas in `objectStates` is the selected design because it:

1. avoids forcing a baseline balance read in `ApplyWriteSet(...)`
2. preserves additive commutativity through ordered commit
3. lets `WriteBack()` materialize unresolved balance ops through `StateDB.AddBalance` / `SubBalance`
4. keeps write-only additive paths from collapsing prematurely into absolute values

The tradeoff is a larger balance-specific change surface in:

1. `Read(...)`
2. `ValidateReadSet(...)`
3. `WriteBack()`
4. preload/cache assumptions

That larger change surface is intentional and acceptable because it is localized to balance handling and preserves the optimization all the way until canonical reads or final materialization.

### `StateDBLastWriterBlockState.Read(BalanceKey(...))`

`Read(BalanceKey(addr), workerID)` should continue to return an absolute balance to callers.

If the canonical overlay currently stores:

1. `set(x)`:
   - return absolute balance `x`
2. `delta(d)`:
   - load the baseline balance
   - resolve `baseline + d`
   - optionally rewrite the canonical overlay entry to `set(baseline + d)`
   - return the resolved absolute balance

Rewriting to `set(...)` on canonical read is reasonable for the same reason it is reasonable in `DeltaTxnState.GetBalance(...)`:

1. once the balance has been observed by a later tx, the real dependency exists
2. repeated reads become cheaper
3. validation still sees the correct versioned object
4. later canonical merges can treat that balance like an ordinary absolute overwrite

### `StateDBLastWriterBlockState.WriteBack()`

`WriteBack()` should become the final materialization point for balance ops:

1. `set(x)` -> `statedb.SetBalance(addr, x)`
2. `delta(+d)` -> `statedb.AddBalance(addr, d)`
3. `delta(-d)` -> `statedb.SubBalance(addr, d)`

Destructed-account handling still applies:

1. if the account is destructed in this block, skip balance materialization just as today
2. destruction continues to dominate stale non-balance writes

### `SequentialBlockState.ApplyWriteSet(...)`

This path also needs explicit delta support.

Even if it is not the main parallel path anymore, it is still used by tests and compatibility wiring. It should implement the same balance-op semantics even though it materializes directly into `StateDB`.
Since `SequentialBlockState` writes directly to `StateDB`, it can materialize balance ops immediately:

1. `set(x)` -> `SetBalance`
2. `delta(+d)` -> `AddBalance`
3. `delta(-d)` -> `SubBalance`

## Validation Rules

Validation should remain purely read-set driven.

### No New Rule For Delta Writes

If a tx only writes `delta(+x)` or `delta(-x)` and never observes the balance, it should not gain a balance read-set dependency.

### Existing Rule Still Applies For Real Balance Reads

If a tx calls `GetBalance(addr)` and observes a base balance, that call still goes through `readFromBase(BalanceKey(addr))`, which records the observed version in `TxReadSet`, and then normalizes the local write to `set(...)`.

Therefore:

1. txs with real balance dependencies still conflict
2. txs with purely additive writes can avoid unnecessary reruns

### Repeated `GetBalance` Calls

After the first `GetBalance` resolves a delta-backed write into `set(...)`, repeated reads should hit the absolute local value and avoid repeated base reads.

## Lifecycle And Edge Cases

### Create + Delta

`CreateAccount(addr)` followed by `AddBalance(addr, x)` in the same tx should work without a forced base read.

At ordered commit time:

1. lifecycle create is applied first
2. the balance write is merged into the canonical overlay
3. if that balance remains a delta, it is only resolved when a later tx reads it or when `WriteBack()` materializes it

### Destruct + Later Writes

The existing rule should remain:

1. destructed accounts should not be recreated by later non-balance writes
2. balance ends at zero

Therefore:

1. `DestructAccount` must override any prior delta
2. `ApplyWriteSet(...)` must continue ignoring non-balance writes for accounts destructed at the same or newer version

### Self-Destruct Beneficiary Credits

This is a natural beneficiary for the change:

1. beneficiary side can become a delta credit
2. destructed account side remains explicit lifecycle plus zero balance

### `Empty(addr)`

`Empty(addr)` currently calls `GetBalance`, `GetNonce`, `GetCodeHash`, and `GetExtra`.

That is correct and should stay:

1. `Empty(addr)` is a real semantic read
2. if balance changed before commit, a tx that depended on `Empty(addr)` should conflict

## Expected Conflict Reduction

This should reduce reruns for patterns like:

1. many txs crediting the same recipient
2. block fee / coinbase / reward balance accumulation
3. self-destruct beneficiary payouts
4. transfer recipients whose balances are only incremented and never read

It will not remove conflicts for:

1. same-sender nonce chains with sender balance checks
2. contract code that branches on balance
3. any path that calls `GetBalance` or `Empty`

## Suggested Implementation Order

1. Extend `StateObjectValue` balance representation to support `set` vs `delta`
2. Add delta-aware helpers and cloning logic in [`parallel_state_types.go`](/users/squ27/avax/Avax-pEVM/graft/coreth/core/parallel/parallel_state_types.go)
3. Introduce the wrapper type over `TxnState`
4. Implement wrapper overrides for `SetBalance`, `AddBalance`, `SubBalance`, and `GetBalance`
5. Make `DestructAccount` explicitly overwrite any prior balance op with absolute zero
6. Teach [`StateDBLastWriterBlockState.ApplyWriteSet(...)`](/users/squ27/avax/Avax-pEVM/graft/coreth/core/parallel/statedb_last_writer_block_state.go) to merge canonical balance ops without eager resolution
7. Teach [`StateDBLastWriterBlockState.Read(...)`](/users/squ27/avax/Avax-pEVM/graft/coreth/core/parallel/statedb_last_writer_block_state.go) to resolve canonical balance deltas on read
8. Teach [`StateDBLastWriterBlockState.WriteBack()`](/users/squ27/avax/Avax-pEVM/graft/coreth/core/parallel/statedb_last_writer_block_state.go) to materialize `set/add/sub` through `StateDB`
9. Teach [`SequentialBlockState.ApplyWriteSet(...)`](/users/squ27/avax/Avax-pEVM/graft/coreth/core/parallel/block_state.go) the same balance-op semantics
10. Add focused unit tests
11. Run broader equivalence experiments

## Test Plan

### TxWriteSet / TxnState Tests

1. `AddBalance` then `AddBalance` coalesces into one positive delta
2. `AddBalance` then `SubBalance` leaves the correct net delta
3. `SetBalance` after delta collapses to absolute set
4. delta after `SetBalance` updates the absolute set in place
5. `GetBalance` with only a delta resolves as `base + delta`
6. the first `GetBalance` over a delta rewrites the local balance entry to `set(...)`
7. repeated `GetBalance` after normalization does not trigger another base read
8. snapshot / revert preserves delta-vs-set shape exactly
9. `DestructAccount` overwrites an existing delta with zero

### BlockState Tests

1. two committed txs that both `delta(+x)` the same recipient produce the serial sum
2. `delta(+x)` followed by `set(y)` yields `y`
3. `set(y)` followed by `delta(+x)` yields `y + x`
4. unresolved canonical delta resolves correctly when a later tx reads the balance
5. `WriteBack()` materializes `delta(+x)` via `AddBalance` and `delta(-x)` via `SubBalance`
6. destructed account still ends with zero balance and does not get recreated by stale writes
7. create-plus-delta matches serial semantics

### Executor / Equivalence Tests

1. hotspot-recipient transfer blocks show fewer reruns than absolute-balance tx-local writes
2. mixed sender/recipient transfer blocks still conflict on sender reads where expected
3. repeated runs produce identical receipts, logs, and state roots

## Resolved Decisions

1. The implementation should be a new wrapper type over `TxnState`, so we can switch between absolute-write and delta-write strategies in tests.
2. `GetBalance` should resolve a delta-backed balance into an absolute `set(...)` and write that result back to the tx-local write set.
3. No extra audit is needed for `read(BalanceKey(...))`, because it is private and only used by `GetBalance`.
4. Conflict instrumentation is deferred until after the implementation lands.

## Remaining Open Questions

1. Do we prefer `Negative + Amount`, separate add/sub helpers, or a signed-256 representation for deltas?
2. After the first pass, do we want lightweight metrics around balance-read conflicts before and after this change?
