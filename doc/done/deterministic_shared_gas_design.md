# Deterministic Executor with Shared Gas — Design

## Goal

Add a new executor mode that runs the existing deterministic scheduler but
swaps the per-worker gas admission for the shared (block-wide) admission
already used by the sequential and OCC executors.

The purpose is measurement, not production correctness: with the same MVCC
bookkeeping, scheduler, version semantics, and validation/commit pipeline as
`deterministic`, we want to isolate the cost contributed by per-worker gas
admission versus the cheaper shared atomic counter. Comparing wall-clock runs
of the two modes attributes the difference directly to the admission strategy
(and to whatever non-determinism it introduces at the gas-limit boundary).

## Non-Goals

- No change to scheduler logic, MVCC visibility rules, or validation/commit.
- No change to the `perWorkerGasAdmission` semantics — the existing
  `deterministic` mode is unaffected.
- We are not claiming this mode is end-to-end deterministic. With a shared
  atomic gas pool, two workers may both observe enough remaining gas
  concurrently and commit in a runtime-race order; that is the cost we are
  trying to expose, not hide.

## Implementation

### Refactor `newDeterministicExecutor` to inject the admission

`newDeterministicExecutor` currently hardcodes:

```go
core, err := newExecutorCore(runtimeCfg, workers,
    newPerWorkerGasAdmission(workers, runtimeCfg.BlockGasLimit))
```

Change it to accept an admission factory as a constructor argument:

```go
func newDeterministicExecutor(cfg Config, runtimeCfg *Runtime, newAdmission func(workers int) gasAdmission) (*DeterministicExecutor, error)
```

The factory takes the resolved worker count so a per-worker admission can size
itself correctly. That keeps the scheduler implementation unchanged and lets
both deterministic factories share one constructor.

### Two factories

In `executor.go`:

- `NewDeterministicExecutorFactory` — unchanged externally; internally passes
  `newPerWorkerGasAdmission(workers, BlockGasLimit)`.
- `NewDeterministicSharedGasExecutorFactory` — new factory that passes
  `newSharedGasAdmission(BlockGasLimit * 2)`. See "Measurement-mode budget"
  below.

### Measurement-mode budget: 2x the block gas limit

In this mode every worker draws against one shared pool. The deterministic
scheduler may re-execute a transaction during validation, and each
re-execution burns gas on the worker EVM that ultimately decrements the same
shared pool. In the worst case every tx re-executes exactly once, so the
total gas charged against the shared pool can reach 2x the canonical block
gas limit.

To prevent the admission from short-circuiting a re-execution under that
worst case, the shared admission is seeded with `2 * BlockGasLimit`. The goal
is to measure scheduler + MVCC overhead, not gas-limit artifacts. The
per-worker variant doesn't need this because each worker has its own budget
and re-executions stay within the worker that owns them.

Add a new string identifier:

```go
ExecutorTypeDeterministicSharedGas = "deterministic-shared-gas"
```

and wire it into `FactoryByType`.

### Reexecute presets

Add two presets in `tests/reexecute/c/vm_reexecute.go` so the mode can be
selected from the existing CLI:

- `parallel-deterministic-shared-gas-base`
- `parallel-deterministic-shared-gas-delta`

Both set `"parallel-execution-type": "deterministic-shared-gas"`.

### Tests

Add a unit test mirroring `TestDeterministicExecutorUsesPerWorkerGasAdmission`
that asserts the new factory installs `*sharedGasAdmission`. The shared
admission already has full coverage from the OCC path; we only need to verify
that the deterministic executor variant constructed through the new factory
selects it.

## Choices considered and rejected

- **Flag on existing factory** instead of a new mode. Rejected: the
  reexecute/microbench wiring uses string identifiers to select executors, and
  threading an orthogonal flag through that surface for one knob is heavier
  than just adding another mode.
- **Hidden test-only wrapper** (à la `deterministic-aligned`). Rejected: this
  is a first-class research mode the user wants to drive from the reexecute
  CLI, not just from the microbench.
