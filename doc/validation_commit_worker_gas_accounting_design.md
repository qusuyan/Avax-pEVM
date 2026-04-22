# Validation And Commit Worker-Gas Accounting Design

## Status

Draft. This document describes the next scheduler-facing step after deterministic validation handoff: charging worker gas for read-set validation and write-set commit work that currently advances wall-clock progress but does not advance the worker EVM gas clock.

It is intentionally narrower than the full deterministic executor design in `doc/done/deterministic_parallel_evm_design.md`. The purpose here is to make validation and commit work visible to worker-gas-based scheduling while defining an initial pricing policy and leaving only the exact fork-by-fork installed constants open.

## Problem

The deterministic executor uses each worker EVM's cumulative top-level gas as its scheduling clock.

Today that clock advances during transaction execution, but it does not advance during:

- read-set validation
- write-set commit

That creates a distortion:

- a worker can spend meaningful time validating and committing transactions
- other workers see that worker as "not moving" in gas order
- the validating worker may continue to own the earliest gas position longer than it should
- execution workers can therefore be blocked behind validation-heavy workers even though real work is being done

The issue is not receipt gas or block gas accounting. The issue is that the scheduler's notion of worker progress is blind to validation-time reads and commit-time writes.

## Goal

Make validation and commit work advance the same worker-gas signal already used by deterministic scheduling.

Concretely:

- during validation, each re-read performed by `BlockState.ValidateReadSet(...)` should increment the validating worker's EVM gas
- during commit, each write applied by `BlockState.ApplyWriteSet(...)` should increment the committing worker's EVM gas
- during commit, adding logs and preimages should also increment the committing worker's EVM gas
- the gas increment should depend on:
  - whether the access is a validation read or a commit write
  - which field is touched
  - later, any additional classification we decide to include

This gives the scheduler a closer approximation of real worker progress without changing the underlying dependency rules.

## Non-Goals

This design does not yet define:

- the exact per-fork scheduler-accounting constants that should be installed for opcodes with dynamic gas behavior
- receipt gas semantics for users
- charging users extra gas for validation, commit, or re-execution work
- block gas limit admission policy for this path, which is specified separately in `doc/done/per_worker_gas_admission_design.md`
- charging for writeback-to-database work
- a broader redesign of MVCC validation or commit semantics

This document is only about making validation and commit work visible to worker gas clocks.

## Why This Needs New Plumbing

The current ownership split is:

- `executorCore` owns `evmByWorker`
- `BlockState` owns validation and write-set application logic

That means the code that knows *which reads and writes are happening* does not currently have access to the object that owns the worker gas clock.

There is one more important constraint:

- `vm.EVM` already tracks cumulative top-level gas internally
- but the mutating helper in `libevm/core/vm/evm.libevm.go` is not exported today

So this change needs two pieces of plumbing:

1. an exported way to bump worker EVM top-level gas
2. a way for `BlockState` to reach the current worker's gas meter during validation and commit

## High-Level Approach

Introduce a small worker-gas metering hook that is installed into `BlockState` after `executorCore` creates worker EVMs.

Then:

- `ValidateReadSet(...)` charges the validating worker once per read it rechecks
- `ApplyWriteSet(...)` charges the committing worker once per write it applies
- `AddLogs(...)` charges the committing worker for log insertion work
- `AddPreimages(...)` charges the committing worker for preimage insertion work

The gas meter is backed by the same worker EVMs already used by deterministic scheduling, so the scheduler automatically starts seeing that progress through existing `workerGasConsumed(...)` calls.

## Design Principles

### 1. Charge Work Where It Is Actually Enumerated

Validation reads should be charged inside `BlockState.ValidateReadSet(...)`, not in `TxnState.ValidateTxn(...)`.

Commit-time state writes should be charged inside `BlockState.ApplyWriteSet(...)`, and commit artifacts should be charged inside `BlockState.AddLogs(...)` and `BlockState.AddPreimages(...)`, not in `BaseTxnState.CommitTxn(...)`.

Those are the layers that already enumerate the concrete reads and writes, so they can charge precisely once per access without duplicating traversal logic elsewhere.

### 2. Keep Scheduler Gas Separate From Receipt Gas

This design changes worker-gas clocks, not transaction gas accounting.

For now:

- receipt `GasUsed` remains execution gas
- users are not charged additional gas for validation, commit, or re-execution work
- block gas admission remains whatever the separately defined admission policy enforces
- validation and commit charges affect worker ordering only

That separation keeps this step small and avoids mixing "scheduler progress accounting" with "consensus transaction gas accounting" before we decide whether they should converge.

### 3. Bind Gas Meters After Worker EVM Initialization

`BlockState` instances are constructed in the runtime builder before `executorCore` creates worker EVMs.

So the wiring cannot happen only in `NewStateDBMVCCBlockState(...)` or `NewStateDBLastWriterBlockState(...)`.

Instead, the executor should:

- build the runtime and blockstate as it does today
- create worker EVMs in `executorCore.initWorkerEVMs()`
- then install a worker-gas meter hook into the blockstate

This keeps ownership clear and avoids making runtime construction depend on partially initialized EVM state.

### 4. Expose Only The Gas-Metering Capability Needed

The motivating requirement is to let `BlockState` advance worker EVM gas.

We do not need `BlockState` to call arbitrary EVM methods.

So even though the implementation is backed by worker EVMs, the exposed surface should stay narrow:

- "charge worker `w` by `delta`"

That can still be described as exposing worker EVM gas accounting to `BlockState`, but it avoids coupling blockstate logic to unrelated EVM behavior.

## Proposed API Shape

### 1. Export A Small EVM Gas-Bump Method

In `libevm/core/vm/evm.libevm.go`, export a method such as:

```go
func (evm *EVM) AddTopLevelGasConsumed(delta uint64)
```

Behavior:

- no-op for `delta == 0`
- atomically increments the same cumulative counter returned by `TopLevelGasConsumed()`

This is the minimal public primitive required by the block executor.

### 2. Add A Worker Gas Meter Interface In `parallel`

Define a small interface near `block_state.go`:

```go
type WorkerGasMeter interface {
    AddTopLevelGas(workerID int, delta uint64) error
}
```

This keeps `BlockState` independent of direct knowledge of `executorCore`.

### 3. Add An Optional Binder Interface For BlockState Implementations

Add a narrow optional interface:

```go
type WorkerGasBindable interface {
    BindWorkerGasMeter(meter WorkerGasMeter)
}
```

Concrete blockstate implementations that want to charge validation and commit work will implement this.

The main `BlockState` interface does not need to grow if we keep this as an optional extension and bind via type assertion.

That keeps unrelated test doubles and temporary implementations simpler.

### 4. Back The Meter With Worker EVMs In `executorCore`

`executorCore` already owns:

- `evmByWorker`

It should provide the backing implementation for `WorkerGasMeter`, for example by adding:

```go
func (c *executorCore) AddTopLevelGas(workerID int, delta uint64) error
```

This method should:

- validate `workerID`
- no-op on `delta == 0`
- look up the worker EVM
- call `evm.AddTopLevelGasConsumed(delta)`

After `initWorkerEVMs()` succeeds, `newExecutorCore(...)` should bind the meter into `runtime.BlockState` when the blockstate supports `WorkerGasBindable`.

## Cost Policy

The implementation should use an explicit policy hook so we do not scatter hardcoded constants through validation and commit loops.

The initial policy should be:

- validation reads of account storage slots cost the same as `SLOAD`
- validation reads of non-storage fields are free
- commit-time storage writes cost according to `SSTORE`
- account creation costs according to `CREATE`
- account self-destruct costs according to `SELFDESTRUCT`
- other commit-time writes such as balance, nonce, code-hash, code, and extra are free
- adding logs costs according to `LOG`, based on the number of topics in `types.Log`
- adding preimages costs according to `KECCAK256` memory cost only, ignoring the per-word hashing charge

This matches the current intuition:

- storage re-reads are the main validation-time cost we care about
- storage writes and lifecycle transitions are the main commit-time costs we care about
- account metadata reads and writes outside storage are not worth charging in this step
- logs and preimages should contribute some scheduler-visible cost because they are real commit-time work, but we keep that model intentionally coarse

The implementation should still keep the schedule behind one policy object so we can tune or extend it later.

One reasonable shape is:

```go
type StateAccessGasPricer interface {
    ValidationReadCost(key AccountFieldKey) uint64
    CommitLifecycleCost(lifecycle AccountLifecycle) uint64
    CommitWriteCost(key AccountFieldKey) uint64
    CommitLogCost(topicCount int) uint64
    CommitPreimageCost(size int) uint64
}
```

The important design point is:

- validation reads and commit writes should obtain their charge from one policy object
- the first implementation should encode the concrete field-level rules above
- the field-specific schedule can still evolve later without changing the plumbing again

### Initial Pricing Table

The first implementation should follow this table:

| Phase | Access | Charge |
| --- | --- | --- |
| Validation | account existence read | `0` |
| Validation | balance / nonce / code / code-hash / extra read | `0` |
| Validation | storage read | `SLOAD` |
| Commit | account create lifecycle | `CREATE` |
| Commit | account self-destruct lifecycle | `SELFDESTRUCT` |
| Commit | balance / nonce / code / code-hash / extra write | `0` |
| Commit | storage write | `SSTORE` |
| Commit | add log | `LOGn`, chosen by `len(log.Topics)` |
| Commit | add preimage | `KECCAK256` memory cost only |

For lifecycle:

- `lifecycleCreated` charges `CREATE`
- `lifecycleDestructed` charges `SELFDESTRUCT`
- `lifecycleCreatedAndDestructed` charges both `CREATE` and `SELFDESTRUCT`

For storage reads:

- use one fixed `SLOAD`-equivalent charge per validated storage slot re-read

For storage writes:

- use one fixed `SSTORE`-equivalent charge per committed storage slot write

For logs:

- charge according to the `LOG` opcode family
- choose `LOG0` through `LOG4` based on the number of topics in `types.Log`
- use the scheduler-accounting cost for that opcode

For preimages:

- charge according to `KECCAK256` memory cost only
- ignore the per-word hashing charge
- the intent is to reflect that adding the preimage has some bounded bookkeeping cost without trying to replay full hashing gas semantics

The exact numeric values should come from a small helper rather than being duplicated inline. For example:

- a jump-table-installed scheduler-accounting `SLOAD` baseline
- a jump-table-installed scheduler-accounting `CREATE` baseline
- a jump-table-installed scheduler-accounting `SELFDESTRUCT` baseline
- a jump-table-installed scheduler-accounting `SSTORE` baseline

The exact constant chosen for each baseline should be made explicit where the jump table installs the scheduler-accounting field.

### Dynamic Gas Caveat

Some EVM operations do not have one fixed cost:

- `SSTORE` depends on current and original storage values
- `SELFDESTRUCT` behavior has EIP-specific conditions
- in the normal interpreter path, those costs are evaluated against the currently bound `StateDB`

That is a problem here because validation and commit happen outside ordinary opcode execution, and the worker EVM may still be bound to a `TxnState` for a different transaction.

If we tried to reuse the EVM's ordinary `dynamicGas` logic directly, we would risk computing gas against the wrong state view.

### Recommended Approach

Use a dedicated state-independent schedule for validation/commit accounting rather than resetting the EVM onto another `TxnState` just to evaluate dynamic gas.

In other words:

- for validation storage reads, charge a fixed `SLOAD`-equivalent amount
- for commit storage writes, charge a fixed `SSTORE`-equivalent amount
- for create and self-destruct lifecycle changes, charge fixed `CREATE` / `SELFDESTRUCT` amounts

This is the recommended default for three reasons:

1. It preserves the meaning of worker-gas accounting as a scheduler-progress signal rather than a second full execution engine.
2. It avoids rebinding worker EVM state during validation or commit, which would make the control flow much more fragile.
3. It avoids subtle bugs where gas is computed against a stale or unrelated `TxnState`.

### Preferred Source Of Truth: VM Pricing Helpers

Rather than hardcoding these constants separately in the parallel executor, the better source of truth is the existing VM gas-definition layer.

The proposal is:

- add one extra gas field to `vm.operation`
- treat that field as the scheduler-accounting replacement for the opcode's dynamic portion
- populate it alongside `dynamicGas` and `constantGas` when fork activators install opcode pricing

Conceptually, `operation` would become something like:

```go
type operation struct {
    execute                 executionFunc
    constantGas             uint64
    dynamicGas              gasFunc
    schedulerAccountingGas  uint64
    ...
}
```

The exact field name can change, but its purpose is:

- provide one fork-aware, state-independent constant for scheduler gas accounting
- represent the scheduler-accounting replacement for the opcode's dynamic portion
- so that `constantGas + schedulerAccountingGas` approximates the total opcode charge we want to mirror for validation/commit accounting

This is a good fit for opcode-like charges such as:

- `SLOAD`
- `SSTORE`
- `CREATE`
- `SELFDESTRUCT`

because those are exactly the operations we want to mirror in validation/commit accounting.

For non-opcode commit artifacts:

- logs should still draw from VM pricing via `LOG0` ... `LOG4`
- preimages should draw from a VM helper for the `KECCAK256` memory-cost component only

So the broader rule is:

- use jump-table-installed scheduler-accounting costs for opcode-shaped charges
- use a VM-owned helper for the `KECCAK256` memory-cost-only preimage charge

### Why This Is Better Than Ad-Hoc Constants In Parallel Code

This approach has a few advantages:

1. Fork-aware pricing stays in one place.
2. The scheduler-accounting constants evolve with the jump table, not with a second disconnected table in `parallel`.
3. The implementation can explicitly distinguish:
   - opcode runtime gas, which may be state dependent
   - scheduler-accounting gas, which must be state independent

That keeps the accounting policy close to the existing gas definitions without forcing validation/commit paths to impersonate real opcode execution.

### Installation Rule

The scheduler-accounting field should be set when opcode pricing is installed, especially in places where `dynamicGas` is configured.

For example:

- when an EIP activator installs `jt[SLOAD].dynamicGas`, it should also install the chosen constant scheduler-accounting `SLOAD` cost
- when an EIP activator installs `jt[SSTORE].dynamicGas`, it should also install the chosen constant scheduler-accounting `SSTORE` cost
- similarly for `CREATE` and `SELFDESTRUCT`

This matters because for several opcodes the ordinary `constantGas` value is not the full story:

- `SLOAD` may move between `constantGas` and `dynamicGas` across forks
- `SSTORE` is primarily dynamic
- `SELFDESTRUCT` mixes constant and dynamic behavior under later EIPs

So the new field should not be inferred from `constantGas`; it should be set explicitly as its own scheduler-facing value.

### Semantics Of The New Field

To be precise, the new field should not mean:

- "the full scheduler-accounting gas for this opcode"

Instead, it should mean:

- "the constant scheduler-accounting substitute for the opcode's dynamic portion"

That way the scheduler-facing total for an opcode is:

```text
constantGas + schedulerAccountingGas
```

This matches the intent you described:

- keep using the opcode's existing `constantGas`
- add one more constant field that stands in for what `dynamicGas` would normally contribute
- use the sum as the total scheduler-accounting charge

Examples:

- for `SLOAD` on forks where the real opcode cost is entirely or partly dynamic, install a scheduler constant that makes `constantGas + schedulerAccountingGas` equal the chosen `SLOAD` accounting total
- for `SSTORE`, where runtime cost is mostly dynamic, `constantGas` may be zero or only partial, so `schedulerAccountingGas` should supply the remaining fixed amount we want the scheduler to observe
- for `CREATE` and `SELFDESTRUCT`, if `constantGas` already carries part of the intended charge, the scheduler field should contribute only the remainder needed to reach the chosen total

This keeps the meaning clean:

- `constantGas` remains the interpreter's ordinary constant opcode charge
- `dynamicGas` remains the interpreter's true state-dependent runtime charge
- `schedulerAccountingGas` is a state-independent approximation of the dynamic portion for validation/commit accounting

### Rule For Choosing The Total Scheduler-Accounting Cost

The chosen total scheduler-accounting cost for an access should depend on what the validation or commit path is actually doing, not just on the fact that the corresponding opcode uses `dynamicGas` during ordinary execution.

In particular, for validation we are re-reading state, not replaying the full original opcode context.

So when choosing the total scheduler-accounting cost:

- start from the execution-time opcode pricing as a reference point
- then choose the scheduler-accounting total based on the actual validation/commit operation being modeled
- for validation storage access, choose the value based on the fact that validation is re-reading the slot

This means the installed scheduler-accounting total does not have to equal every execution-time dynamic-gas outcome the interpreter could observe in a full transaction context.

Instead, it should equal the one state-independent total we think best represents:

- "re-read this storage slot during validation"
- "apply this storage write during commit"
- "record this log"
- "record this preimage"

The same principle applies to lifecycle operations:

- the chosen scheduler-accounting total should reflect the commit-time bookkeeping we are approximating
- not every conditional branch the full opcode-level dynamic gas might have taken during ordinary execution

### Export Surface

The scheduler-accounting costs used by `parallel` should be retrievable through small exported helpers rather than by reaching into `operation` from outside `vm`.

For opcode-derived costs, `vm` can expose a helper along the lines of:

```go
func LookupSchedulerAccountingCost(rules params.Rules, op OpCode) (uint64, error)
```

This helper should return the total scheduler-accounting cost for the opcode:

```text
constantGas + schedulerAccountingGas
```

not just the replacement-dynamic portion by itself.

Internally, `vm` can still store the new field as the dynamic replacement and sum it with `constantGas` when answering the exported lookup.

For preimages, `vm` should also expose a helper that returns the chosen `KECCAK256` memory-cost-only accounting value for a payload size.

That lets the `parallel` package:

- ask `vm` for the fork-correct `SLOAD`, `SSTORE`, `CREATE`, and `SELFDESTRUCT` scheduler-accounting constants
- ask `vm` for the fork-correct `LOG0` ... `LOG4` scheduler-accounting constants
- ask `vm` for the chosen `KECCAK256` memory-cost-only accounting value for preimages
- avoid duplicating fork selection logic

### Relationship To `StateAccessGasPricer`

With this approach, `StateAccessGasPricer` should remain, but it becomes a thin mapping layer from state access kind to VM-derived scheduler-accounting cost.

For example:

- validation storage read -> scheduler-accounting gas for `SLOAD`
- commit storage write -> scheduler-accounting gas for `SSTORE`
- lifecycle create -> scheduler-accounting gas for `CREATE`
- lifecycle destruct -> scheduler-accounting gas for `SELFDESTRUCT`
- commit log -> scheduler-accounting gas for the corresponding `LOGn`
- commit preimage -> VM helper for `KECCAK256` memory-cost-only accounting
- all other currently free accesses -> `0`

So the pricer remains useful, but it should draw its constants from `vm` rather than inventing them independently.

### Alternative Considered: Reset The EVM State Before Validation / Commit

An alternative would be:

- temporarily reset the worker EVM onto the validating or committing transaction's `TxnState`
- invoke the same gas logic the interpreter uses for `SLOAD`, `SSTORE`, `CREATE`, or `SELFDESTRUCT`
- then restore the prior EVM state

This would be more faithful to opcode gas semantics, but it is not a good fit for this step.

It would introduce several new risks:

- the worker EVM is currently treated as the worker's long-lived gas clock, not as a scratch interpreter for validation/commit bookkeeping
- validation and commit are not running in the same execution context as the original opcode
- `SSTORE` dynamic gas depends on state relationships such as original/current/new values that are not naturally represented by the commit loop
- temporary rebinding increases the chance of coupling scheduler bookkeeping to unrelated EVM interpreter invariants

For those reasons, this design recommends state-independent scheduler-accounting costs rather than EVM-state rebinding.

## Where Charges Happen

### Validation

`BaseTxnState.ValidateTxn(...)` should remain a thin wrapper.

The concrete charging work belongs in `BlockState.ValidateReadSet(...)`.

For each account in the read set:

- if existence is rechecked, charge `0`
- for each non-storage object field rechecked, charge `0`
- for each storage slot rechecked, charge the fixed `SLOAD`-equivalent validation-read cost

The charge should happen when the validation code performs that re-read work, regardless of whether validation eventually succeeds or fails.

That matches the goal: we are charging for work performed, not only for successful validation outcomes.

### Commit

`BaseTxnState.CommitTxn(...)` should remain responsible for calling `ApplyWriteSet(...)`, `AddLogs(...)`, and `AddPreimages(...)`.

The concrete charging work belongs in `BlockState.ApplyWriteSet(...)`.

For each account in the write set:

- if lifecycle state is applied, charge fixed lifecycle costs:
  - `CREATE` for create
  - `SELFDESTRUCT` for self-destruct
- if balance is written, charge `0`
- if nonce is written, charge `0`
- if code hash is written, charge `0`
- if code is written, charge `0`
- if extra is written, charge `0`
- for each storage slot written, charge the fixed `SSTORE`-equivalent commit-write cost

As with validation, the charge should occur where the write is actually processed.

### Commit Artifacts

`BaseTxnState.CommitTxn(...)` also calls:

- `AddLogs(...)`
- `AddPreimages(...)`

Those should participate in worker-gas accounting as well.

For logs:

- charge in `BlockState.AddLogs(...)`
- charge the committing worker based on the number of topics in each `types.Log`
- map that to the corresponding `LOG0` ... `LOG4` scheduler-accounting cost

For preimages:

- charge in `BlockState.AddPreimages(...)`
- charge the committing worker using the `KECCAK256` memory-cost portion only
- do not charge the per-word hashing cost

These charges still affect only scheduler accounting, not receipt gas or user-visible gas consumption.

## Worker Identity Rules

The worker to charge is the worker performing the current phase:

- validation charges belong to the validating worker ID passed into `ValidateReadSet(...)`
- commit charges belong to the committing worker ID

For commit, this is especially important because the current code path separates:

- the worker that originally executed the transaction
- the worker that later validates and commits it

The new charges must advance the validating/committing worker's EVM gas clock, not the original execution worker's clock.

## Required Commit-Path Plumbing Change

Today `BlockState.ApplyWriteSet(...)` does not receive worker identity.

That is not enough for this design.

We need the committing worker ID at the point where writes are enumerated and charged.

The simplest fix is to thread worker identity through commit:

- change `TxnState.CommitTxn(...)` to accept `commitWorkerID int`
- change `BaseTxnState.CommitTxn(...)` to pass that worker ID into `BlockState.ApplyWriteSet(...)`, `BlockState.AddLogs(...)`, and `BlockState.AddPreimages(...)`
- update `executorCore.commitTx(...)` to pass the worker currently performing commit

That implies updating the `BlockState` interface from:

```go
ApplyWriteSet(txIndex int, version ObjectVersion, ws *TxWriteSet) error
```

to:

```go
ApplyWriteSet(txIndex int, version ObjectVersion, workerID int, ws *TxWriteSet) error
```

and similarly changing:

```go
AddLogs(txIndex int, logs []*types.Log) error
AddPreimages(txIndex int, preimages map[common.Hash][]byte) error
```

to:

```go
AddLogs(txIndex int, workerID int, logs []*types.Log) error
AddPreimages(txIndex int, workerID int, preimages map[common.Hash][]byte) error
```

These interface changes are structurally required for commit-time charging of writes, logs, and preimages.

Validation already has worker identity available.

## Deterministic Executor Implications

This change is scheduler-facing, so the deterministic executor needs a small follow-on adjustment.

### Current Behavior

Today `runValidationTask(...)` samples `workerGas` before validation and uses it immediately to derive:

- validation snapshot version
- commit version
- later, commit completion position

That is safe only because validation and commit currently do not advance worker gas.

### New Requirement

Once validation and commit start charging worker gas:

- the validating worker's gas can increase during `validateTx(...)`
- the same worker's gas can increase again during `commitTx(...)`

So the deterministic path should stop assuming one pre-validation gas sample is good for the whole validation/commit sequence.

### Proposed Sampling Rules

Use separate gas samples for separate boundaries:

1. Sample worker gas before validation to build the validation snapshot version.
2. If validation succeeds and no re-execution is needed, sample worker gas again after validation and before commit to build the commit version.
3. After commit finishes, sample worker gas again to publish `commitCompletionPos`.
4. If validation fails and the transaction is re-executed, sample worker gas again after validation before choosing the re-execution snapshot and later before the final commit.

This preserves the meaning of each boundary:

- validation snapshot represents what was visible when validation started
- commit version represents the worker position when commit begins
- commit completion position represents the worker position after commit work has actually been performed

### Consequence

After this change, it is no longer necessary for:

- validation snapshot version
- commit version

to be numerically identical in the deterministic executor.

That equality is an artifact of the current "validation/commit cost zero" implementation, not a requirement of the scheduler model.

## OCC / Sequential Executors

The same blockstate charging hooks can be wired for all executors, but the primary behavioral goal is deterministic scheduling.

In non-deterministic executors:

- charging validation and commit worker gas may still be useful for observability and future policy work
- but it should not change correctness rules

If needed, those executors can initially bind the same meter and accept the new accounting without additional scheduling changes.

## Concrete Implementation Plan

### Phase 1: Export EVM Gas Bump

In `libevm/core/vm/evm.libevm.go`:

- export a public method to increment top-level gas consumed
- keep `TopLevelGasConsumed()` semantics unchanged

Tests to add:

- exported bump method increments the same cumulative counter read by `TopLevelGasConsumed()`
- zero delta is a no-op

### Phase 2: Add Worker Gas Meter Binding

In `graft/coreth/core/parallel`:

- add `WorkerGasMeter`
- add `WorkerGasBindable`
- store the bound meter in `StateDBMVCCBlockState`
- store the bound meter in `StateDBLastWriterBlockState`
- optionally store it in `SequentialBlockState` for interface consistency, even if early behavior is mostly no-op

In `graft/coreth/core/parallel/blockexecutor/runtime_state.go`:

- make `executorCore` implement `WorkerGasMeter`
- bind the meter into blockstate after worker EVM initialization

Tests to add:

- blockstate can be constructed before worker EVMs and bound afterward
- invalid worker IDs returned through the meter surface fail cleanly

### Phase 3: Thread Commit Worker Identity

Update:

- `BlockState.ApplyWriteSet(...)`
- `BlockState.AddLogs(...)`
- `BlockState.AddPreimages(...)`
- `TxnState.CommitTxn(...)`
- `BaseTxnState.CommitTxn(...)`
- all concrete blockstates
- all test doubles implementing these interfaces

Tests to add:

- commit path charges the worker performing commit, not the original execution worker
- log/preimage charges are attributed to the worker performing commit

### Phase 4: Add Charging Loops In BlockState

For both MVCC and LWW blockstates:

- charge validation reads inside `ValidateReadSet(...)`
- charge commit writes inside `ApplyWriteSet(...)`

Use a shared helper where it reduces duplication, for example:

- `chargeValidationRead(workerID, key)`
- `chargeCommitWrite(workerID, key)`
- `chargeLifecycleWrite(workerID, lifecycle)`
- `chargeCommitLog(workerID, topicCount)`
- `chargeCommitPreimage(workerID, size)`

Tests to add:

- each validated read bumps worker gas once
- each committed write bumps worker gas once
- each committed log bumps worker gas according to its topic count
- each committed preimage bumps worker gas according to the chosen `KECCAK256` memory-cost-only rule
- failed validation still charges the reads it actually performed
- zero-cost policy leaves worker gas unchanged

### Phase 5: Adjust Deterministic Boundary Sampling

Update `graft/coreth/core/parallel/blockexecutor/deterministic_executor.go` so validation/commit boundary metadata uses fresh worker-gas samples at the right times.

Tests to add:

- validation charges advance the validating worker's gas before commit version is chosen
- commit charges advance the committing worker's gas before `commitCompletionPos` is published
- deterministic scheduling changes when validation-heavy work consumes worker gas
- re-execution path uses fresh worker gas after validation charging

## Suggested Helper Structure

To keep the blockstate files readable, the charging logic should probably be factored into a small helper shared by MVCC and LWW implementations.

For example, in `graft/coreth/core/parallel`:

```go
type stateAccessGasMeter struct {
    meter  WorkerGasMeter
    pricer StateAccessGasPricer
}
```

With helpers such as:

```go
func (m *stateAccessGasMeter) chargeValidationExists(workerID int)
func (m *stateAccessGasMeter) chargeValidationRead(workerID int, key AccountFieldKey)
func (m *stateAccessGasMeter) chargeCommitLifecycle(workerID int, lifecycle AccountLifecycle)
func (m *stateAccessGasMeter) chargeCommitWrite(workerID int, key AccountFieldKey)
```

This keeps:

- policy lookup
- nil-meter handling
- zero-delta handling

out of the core blockstate algorithms.

## Testing Strategy

The most important tests are not the exact gas numbers yet. They are the accounting shape.

We should add focused coverage for:

- blockstate validation reads increment the validating worker's EVM gas
- blockstate commit writes increment the committing worker's EVM gas
- blockstate log insertion increments the committing worker's EVM gas
- blockstate preimage insertion increments the committing worker's EVM gas
- validation charges are attributed to the worker doing validation
- commit charges are attributed to the worker doing commit
- deterministic scheduler decisions observe the updated worker gas
- existing receipt cumulative gas behavior does not change
- user-visible tx gas accounting does not change

Because this feature crosses package boundaries, we should expect to touch tests in:

- `libevm/core/vm/evm.libevm_test.go`
- `graft/coreth/core/parallel/*_test.go`
- `graft/coreth/core/parallel/blockexecutor/*_test.go`

## Open Questions

These are intentionally left open for the next pass:

- what exact scheduler-accounting constant should each fork install for:
  - `SLOAD`
  - `SSTORE`
  - `SELFDESTRUCT`
  - `CREATE`, if we later want something different from the current opcode constant
- what exact scheduler-accounting constants should each fork install for:
  - `LOG0` ... `LOG4`
  - `KECCAK256` memory-cost accounting
- should lifecycle transitions be charged separately from field writes, or remain exactly `CREATE` / `SELFDESTRUCT` as proposed here?
- should write-set charging count only writes that materially update canonical blockstate, or every write enumerated from the write set?
- should validation/commit gas eventually also feed block gas admission, or remain scheduler-only?

## Expected Outcome

After this change:

- validation-heavy workers will advance their worker gas clocks while re-reading state
- commit-heavy workers will advance their worker gas clocks while applying writes
- deterministic scheduling will see that progress through the same worker-gas signal it already uses today
- execution workers will be less likely to appear "behind" workers that are actually doing substantial validation/commit work

This gives us the plumbing needed to implement the initial field-by-field schedule now and refine the exact constants in a follow-up step if needed.
