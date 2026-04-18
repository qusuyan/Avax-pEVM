# Per-Worker Gas Admission Design

## Goal

Refactor gas admission in `graft/coreth/core/parallel/blockexecutor/runtime_state.go` so that the executor core no longer hardcodes one global `remainingGas` counter.

The target implementation is:

- `executorCore` exposes `remainingGas(...)` and `consumeGas(...)`
- both functions take worker identity as input
- the caller may pass worker ID directly or derive it from `ctx`
- the concrete gas-accounting policy is selected by the executor

This keeps the execution path shared while allowing:

- OCC-style execution to keep one block-wide gas counter for all workers
- deterministic execution to use one gas counter per worker

The intent is to make gas admission a small pluggable policy rather than a property baked into `executorCore`.

## Implementation Plan

### 1. Move gas accounting behind executor-core helpers

Replace the current hardcoded field:

- `remainingGas atomic.Uint64`

with helper methods on `executorCore`:

- `remainingGas(workerID int) uint64`
- `consumeGas(workerID int, gasUsed uint64) (uint64, error)`

If it is more convenient at call sites, the same API can also have `ctx`-based wrappers:

- `remainingGasFromContext(ctx context.Context) (uint64, error)`
- `consumeGasFromContext(ctx context.Context, gasUsed uint64) (uint64, error)`

The important part is that the worker identity is available at the gas-accounting boundary.

### 2. Introduce a small gas-accounting policy in `executorCore`

`executorCore` should own a gas-accounting object rather than a single atomic counter.

The shape can stay minimal. For example:

```go
type gasAdmission interface {
    RemainingGas(workerID int) uint64
    ConsumeGas(workerID int, gasUsed uint64) (uint64, error)
}
```

Then `executorCore` holds:

```go
gasAdmission gasAdmission
```

This keeps all existing executor logic intact while moving the policy choice into construction time.

### 3. Add a shared block-wide implementation for OCC

The OCC and sequential paths should continue using the current behavior:

- one shared atomic `uint64`
- all workers read from the same remaining-gas view
- all workers consume from the same remaining-gas pool

That implementation is effectively today's logic moved behind the new interface.

Conceptually:

```go
type sharedGasAdmission struct {
    remaining atomic.Uint64
}
```

Its behavior should match the current `runtime_state.go` semantics exactly.

### 4. Add a per-worker implementation for deterministic execution

The deterministic executor should use a separate remaining-gas counter per worker.

Conceptually:

```go
type perWorkerGasAdmission struct {
    remaining []atomic.Uint64
}
```

Initialization should seed each worker slot with that worker's starting gas budget.

This document does not define how those worker budgets are chosen. It only defines the implementation structure needed so the deterministic executor can stop sharing one global gas counter.

### 5. Select the gas policy when constructing the executor

The split should happen when building `executorCore`.

The simplest shape is:

- sequential / OCC executors construct `executorCore` with shared gas admission
- deterministic executor constructs `executorCore` with per-worker gas admission

That can be done either:

- by adding a parameter to `newExecutorCore(...)`
- or by adding separate constructor helpers for the two cases

The goal is to keep the branching at construction time, not scattered through execution code.

### 6. Update execution-time reads of remaining gas

Today `executeTx(...)` passes `c.remainingGas.Load()` into `runtime.ExecuteTx(...)`.

That should become:

- `c.remainingGas(workerID)`

so each executor sees the correct gas view for that worker.

This is the main admission-side change during execution.

### 7. Update commit-time gas consumption

Today `commitTx(...)` checks and consumes gas through the single shared counter.

That should become:

- read remaining gas for the committing worker
- consume gas through the worker-aware `consumeGas(...)`

The commit path remains shared; only the backing gas policy changes.

### 8. Keep receipts and cumulative gas behavior explicit

After this change, we should be careful about what the `remainingAfter` return value means.

For a shared block-wide gas counter:

- `remainingAfter` is block-wide remaining gas

For a per-worker gas counter:

- `remainingAfter` is that worker's remaining gas

If receipt building still needs block-level cumulative gas, that value should be computed separately rather than inferred from a worker-local remaining-gas counter.

So the refactor should avoid accidentally reusing worker-local gas as block-level receipt gas.

### 9. Add focused tests for both policies

Tests should cover:

- shared gas admission preserves current OCC behavior
- per-worker gas admission isolates workers from each other's remaining gas
- execution receives the expected worker-specific remaining gas value
- commit consumes from the expected policy bucket
- exceeding gas on one worker does not mutate another worker's budget in the per-worker mode

The existing `blockexecutor` tests are already a good home for these cases because both executors already share the same runtime scaffold.

### 10. Keep the change narrow

This refactor should not redesign:

- worker gas clocks used for version assignment
- validation scheduling
- MVCC visibility rules
- how worker budgets are derived from the block gas limit

The purpose of this change is only to replace one hardcoded global counter with a worker-aware gas-accounting hook.
