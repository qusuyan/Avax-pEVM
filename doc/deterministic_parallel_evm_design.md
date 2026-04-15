# Deterministic Parallel EVM Design

## Status

Draft. This document captures the current design for task 1 only: a deterministic EVM for executing the transactions in a fixed block. It does not yet cover the full block-construction algorithm from a transaction set.

## Goal

Given a fixed block, parallel execution should produce the same final outcome regardless of thread interleaving, machine timing, or transient races between execution and commit.

Determinism comes from:

- deterministic worker progress order
- deterministic read visibility
- deterministic commit versions
- deterministic validation and re-execution

## Scope

This design covers:

- deterministic worker scheduling for execution and validation
- a new MVCC block-state implementation
- snapshot-aware transaction execution
- validation and re-execution rules
- worker gas clocks and version assignment

This design does not yet cover:

- the new algorithm that turns a transaction set into a chain of blocks
- the final per-worker gas admission model for block construction
- replacing the existing non-MVCC block state

## High-Level Model

Each worker is assigned a monotonically increasing logical clock derived from gas consumption. Transactions use that clock to define:

- a speculative-execution `startVersion`, sampled when execution begins
- a tagged snapshot version, sampled when validation or re-execution begins
- a `commitVersion`, sampled when the transaction commits

All state reads during speculative execution must resolve against the transaction's fixed `startVersion`. A transaction may only observe values whose version is strictly less than its `startVersion`.

All writes committed by a transaction are tagged with its `commitVersion`.

If validation later determines that a recorded read is no longer the correct predecessor under the transaction's fixed `startVersion`, the transaction aborts and re-executes with a fresh tagged snapshot version.

## Ordering Model

### Version Order

Each committed version is:

- `Version = (gasConsumed, txIndex)`

Speculative execution snapshots use a cutoff form:

- `startVersion = (gasConsumedAtTaskStart, 0)`

Validation, re-execution, and commit use tagged versions:

- `taggedVersion = (gasConsumedAtTaskBoundary, txIndex)`

Versions are totally ordered lexicographically:

1. smaller `gasConsumed` comes first
2. ties are broken by smaller `txIndex`

This separation is intentional:

- `startVersion` is only a snapshot cutoff and is never assigned to committed writes
- validation and re-execution may use a tagged cutoff so they include same-gas predecessors at the current canonical boundary
- `commitVersion` is assigned only to committed writes and uses `txIndex` to break ties deterministically

### Intended Ordering Invariant

The central invariant is:

- if transaction `A` starts at a version earlier than transaction `B` commits, then `A` must not observe `B`'s writes during execution

Equivalently:

- execution-time visibility is determined entirely by `startVersion`
- commit-time publication is determined entirely by `commitVersion`
- runtime races must not affect visibility

In particular:

- execution reads only committed versions strictly less than `startVersion`
- same-gas commits do not become visible to a transaction whose `startVersion` is `(gas, 0)`
- committed writes at the same gas are ordered deterministically by `txIndex`

## Worker Gas Clock

Each worker exposes a monotonic logical gas clock:

- gas consumed by transactions already committed on that worker
- plus the live gas consumed by the currently executing transaction

The scheduler should consume a worker-level monotonic consumed-gas signal, not arbitrary frame-local gas directly.

Conceptually:

- `liveConsumed = currentTopLevelConsumedGas`
- `workerGasConsumed = committedGas + liveConsumed`

### Requirements

The worker gas clock must be:

- monotonic while a transaction is executing
- stable while the worker is idle
- visible to the executor before task scheduling decisions

### Phase-3 Interface Direction

Phase 3 should expose this signal as an explicit worker-facing API rather than asking the scheduler to inspect frame-local interpreter state directly.

A reasonable shape is:

- the EVM exposes a cumulative top-level consumed-gas counter for that worker EVM
- the executor snapshots a per-run baseline when a transaction starts and uses deltas from that baseline as the live transaction progress signal
- that value is readable concurrently by the executor while the worker is executing

The important semantic point is that this signal tracks top-level transaction progress, including gas consumed by nested calls. It must not report only the currently active frame's local gas.

One simple implementation strategy is to maintain a separate accumulated consumed-gas field instead of deriving progress only from `Contract.Gas`. In that model:

- every `UseGas` in any frame contributes to one shared top-level consumed-gas counter
- gas forwarded from a parent into a child frame is not itself treated as consumption
- parent call-like opcodes count only their own non-forwarded gas charge
- child execution advances the same shared counter as it burns gas

## Transaction Lifecycle

### Executor vs Driver Responsibilities

For phase 2, the cleanest split is:

- the executor owns deterministic scheduling and version assignment
- the driver owns transaction-environment mechanics

Concretely, the executor should be responsible for:

- choosing when a transaction starts execution
- choosing when a validated transaction commits
- assigning the transaction `startVersion`
- assigning the transaction `commitVersion`
- writing those versions into `TxnState`
- deciding when a validation failure triggers re-execution

The driver should be responsible for:

- preparing a worker-local execution context
- reusing the per-worker EVM
- reusing or resetting `TxnState`
- running `ApplyMessage`
- validating the transaction read set against the transaction's already-assigned validation snapshot
- committing the already-versioned write set
- building receipts and writing block state back

This keeps version ownership in exactly one place. The driver should not invent snapshot or commit versions on its own, because doing so spreads deterministic ordering logic across two layers.

### Current Phase-2 Implementation Note

The long-term target remains worker-gas-based version assignment.

However, until the full worker gas clock and scheduling rules are wired through end-to-end, phase 2 should still keep the ownership boundary above:

- the executor assigns versions
- the driver consumes them

In the current implementation, that means the executor may temporarily assign versions from a monotonic committed-gas frontier that is globally ordered by canonical commit order. This preserves MVCC append ordering while keeping the API and responsibility split aligned with the eventual worker-clock design.

### Start Version

When a worker is allowed to schedule a transaction execution task:

1. it waits until its current worker gas clock is the least among all workers
2. ties are broken by worker ID
3. it samples `startVersion`
4. it claims the task
5. it executes the transaction against that fixed snapshot

For task 1, the intended concrete form is:

- `startVersion = (workerGasAtTaskStart, 0)`

This strict cutoff prevents speculative execution from observing same-gas commits that may still be running in parallel.

### Validation And Re-Execution Snapshot

When a transaction is validated or re-executed:

1. the worker samples the current worker gas clock at that boundary
2. it forms a tagged snapshot version using the transaction index
3. validation or re-execution runs against that tagged cutoff

For task 1, the intended concrete form is:

- `taggedVersion = (workerGasAtTaskBoundary, txIndex)`

Validation and re-execution are allowed to use this tagged cutoff because they are intended to run without another commit racing on the same visibility boundary. This makes same-gas predecessors visible when they should be.

### Commit Version

When a transaction is ready to commit:

1. the worker again obeys deterministic scheduling rules
2. it samples `commitVersion` from the worker gas clock
3. it publishes the write set into MVCC block state at `commitVersion`

For task 1, the intended concrete form is:

- `commitVersion = (workerGasAtCommit, txIndex)`

If validation succeeds without re-execution, the gas component of `commitVersion` may be unchanged from the earlier task boundary. The `txIndex` tie-breaker still makes the committed version unique and deterministic.

## Snapshot Visibility Rule

During speculative execution, each transaction reads from a fixed snapshot defined by `startVersion`.

For any account field or storage slot:

- the visible value is the newest committed version strictly less than `startVersion`

This is a strict rule. Execution must not perform best-effort reads against the latest visible state at the moment of the read, because that would allow timing races to change whether a transaction succeeds or fails.

## Validation Rule

Validation is predecessor-based.

Execution and validation intentionally use different cutoffs:

- execution reads resolve against the transaction's fixed `startVersion`
- validation re-resolves those same keys against the later tagged validation snapshot

The purpose of validation is to detect writes that committed after execution began but before the transaction is validated.

For each recorded read:

- resolve the newest version strictly less than the validation snapshot
- compare that predecessor version against the version observed during execution

Validation succeeds only if every read still resolves to the same predecessor version.

Validation fails if:

- a newly committed write with version less than the validation snapshot changes the predecessor visible to the transaction

Validation does not fail merely because:

- a newer write with version greater than or equal to the validation snapshot exists

That newer write is outside the validation cutoff being checked.

Because the validation snapshot is tagged with `txIndex`, same-gas writes from earlier canonical transactions are included when they should be.

## Re-Execution Rule

If validation fails:

- discard the speculative result
- sample a fresh tagged snapshot version
- re-execute the transaction
- produce a fresh read set and write set
- commit under a fresh `commitVersion`

This retry behavior is deterministic because both visibility and scheduling are deterministic.

## Block State Design

### Existing State

The current block state should remain unchanged.

### New State

Add a new MVCC block-state implementation alongside the current implementation.

The new implementation must support:

- snapshot-aware existence reads
- snapshot-aware object reads
- versioned writes
- predecessor-based validation

### Conceptual Interface

At a high level, the new block state needs operations equivalent to:

- `Exists(addr, workerID, snapshotVersion)`
- `Read(addr, key, workerID, snapshotVersion)`
- `ApplyWriteSet(txIndex, commitVersion, ws)`
- `ValidateReadSet(rs, snapshotVersion, workerID)`
- `AddLogs(txIndex, logs)`
- `AddPreimages(txIndex, preimages)`
- `WriteBack(deleteEmptyObjects)`
- `Commit(block, deleteEmptyObjects, opts...)`

Whether `snapshotVersion` is passed explicitly on each call or stored in transaction state and forwarded internally is an implementation detail. The important part is that the MVCC boundary is snapshot-aware.

## MVCC Data Model

The current last-writer-wins structure is not sufficient. The new state must retain version history.

Tracked objects include:

- account existence
- balance
- nonce
- code hash
- code
- extra
- storage slots

For each tracked object, the MVCC state must support:

- append a new `(version, value)` pair
- find the newest version strictly less than a given `snapshotVersion`

### Initial Implementation Preference

The first implementation should optimize for correctness and simplicity rather than ultimate performance.

A reasonable starting point is:

- append-only version chains per tracked object
- reverse scan for predecessor lookup

This can be optimized later if profiling shows it is necessary.

## Transaction State Design

Each `TxnState` should carry:

- transaction identity
- worker ID
- `startVersion`
- `commitVersion`
- read set
- write set
- logs
- preimages

### Read Behavior

When reading:

1. check the local write set first
2. otherwise read from the MVCC block state using the transaction's fixed `startVersion`

### Commit Behavior

When committing:

1. sample `commitVersion`
2. publish the write set at `commitVersion`
3. publish logs and preimages with the same transaction result

## Executor Rules

The executor should apply the same deterministic gating rule before scheduling either:

- execution tasks
- validation+commit tasks

Scheduling rule:

- a worker may schedule its next task only when its worker gas clock is the least among all workers
- ties are broken by worker ID

This is intended to create a deterministic global progress frontier while still allowing a worker to start early once peer progress has advanced far enough.

For task selection, workers choose between only two task classes:

- `validate+commit`
- `execute`

Validation+commit has priority over execute.

## Validation Availability Rule

Validation does not become globally claimable at an arbitrary moment. Instead, validation task `V(i)` becomes available only when its unique blocking task finishes.

The blocking task for `V(i)` is:

- execution `E(i)`, if `E(i)` has not yet finished
- otherwise `V(i-1)`, if transaction `i-1` has not yet finished validation+commit

This means a validation task is enabled only when both conditions hold:

- the transaction's latest execution attempt has finished
- the previous transaction has finished validation+commit

Availability transition must be atomic with completion of the blocking task.

Operationally:

- when a worker finishes the task that was blocking `V(i)`, that worker immediately continues into `V(i)` if `V(i)` is now enabled
- no other worker may observe `V(i)` as independently claimable before that handoff is resolved

This prevents races where one worker makes a validation task available at the same moment another worker is choosing between validation and execution.

## Driver Rules

For task 1, the driver should support:

- worker-scoped gas clock sampling
- `startVersion` assignment
- `commitVersion` assignment
- deterministic interaction with the MVCC block state
- atomic enable-and-handoff of validation+commit tasks

The broader change from block-wide gas admission to per-worker gas admission is intentionally left to later work.

## Correctness Summary

This design aims to guarantee:

- execution reads are deterministic because they are snapshot-bounded
- commit order is deterministic because versions are deterministic
- validation is deterministic because it checks predecessor visibility under the original snapshot
- re-execution is deterministic because failed transactions restart under a fresh deterministic snapshot

Together, these properties make the final accepted execution equivalent to a deterministic serialization by version order.

## Implementation Plan

This project is intended to keep both:

- the existing OCC path
- the new deterministic MVCC path described in this document

The deterministic work should therefore be added alongside the current implementation rather than replacing it.

### Phase 1: Add MVCC Block State

1. add a new MVCC `BlockState` implementation alongside the current last-writer-wins `BlockState`
2. keep the existing OCC block state semantics unchanged
3. implement version histories for:
   - account existence
   - balance
   - nonce
   - code hash
   - code
   - extra
   - storage slots
4. implement predecessor lookup for reads under a fixed `startVersion`
5. implement predecessor-based validation for the MVCC path

Tests to add in this phase:

- predecessor lookup returns the newest committed version strictly less than `startVersion`
- same-gas commits are ordered deterministically by `txIndex`
- validation succeeds when the observed predecessor is unchanged
- validation fails when a newly committed predecessor less than `startVersion` appears
- validation does not fail for writes greater than or equal to `startVersion`

### Phase 2: Add Snapshot-Aware Transaction State

1. add `startVersion` plumbing to the transaction state used by the deterministic path
2. make reads obey:
   - local write set first
   - otherwise MVCC block state at fixed `startVersion`
3. record the observed predecessor version in the read set
4. change commit plumbing so committed versions are provided by the scheduling policy rather than synthesized locally
5. keep the existing OCC transaction-state behavior intact unless shared code can support both paths without semantic change

Tests to add in this phase:

- repeated reads within one execution attempt stay pinned to the same snapshot
- local writes override snapshot reads
- re-execution gets a fresh tagged snapshot version
- re-execution produces a fresh read set and write set

### Phase 3: Expose Worker Gas Progress From EVM

1. expose a worker-consumable monotonic cumulative gas signal from the EVM, with worker code deriving per-run progress from baselines it records at run start
2. define worker gas as:
   - gas consumed by already committed transactions on that worker
   - plus live gas consumed by the current top-level execution
3. ensure the scheduler can observe this signal before task scheduling decisions, with worker liveness owned by the scheduler rather than a separate EVM-side active flag

Tests to add in this phase:

- worker gas is monotonic while a transaction executes
- worker gas is stable while the worker is idle
- observed gas corresponds to top-level execution progress rather than arbitrary nested frame state

### Phase 4: Add Deterministic Scheduler

1. implement a new deterministic executor mode instead of changing the existing OCC executor semantics
2. make workers choose between only:
   - `validate+commit`
   - `execute`
3. give `validate+commit` priority over `execute`
4. enforce deterministic gating:
   - the worker with the least gas clock may schedule next
   - ties are broken by worker ID
5. implement deterministic scheduler-owned version sampling:
   - expose or consume worker gas clocks at the scheduler boundary
   - sample `startVersion` as `(workerGasAtTaskStart, 0)`
   - sample validation/re-execution snapshots as `(workerGasAtTaskBoundary, txIndex)`
   - sample `commitVersion` as `(workerGasAtCommit, txIndex)`
   - keep this policy specific to the deterministic scheduler so other schedulers can coexist unchanged
6. implement the validation availability rule:
   - `V(i)` becomes available only when its blocking task finishes
   - the blocking task is either `E(i)` or `V(i-1)`
   - enable-and-handoff is atomic

Tests to add in this phase:

- workers respect min-gas deterministic gating
- validation has priority over execution
- speculative `startVersion` is sampled as `(workerGasAtTaskStart, 0)`
- validation and re-execution use tagged snapshots `(workerGasAtTaskBoundary, txIndex)`
- `commitVersion` is sampled as `(workerGasAtCommit, txIndex)`
- commit versions remain unique and deterministic even when multiple commits happen at the same gas value
- a newly enabled validation task is immediately handed to the worker that unblocked it
- no other worker can race to observe that validation task as independently claimable
- failed validation causes deterministic re-execution with a fresh snapshot

### Phase 5: End-to-End Comparison And Regression Coverage

1. compare sequential execution, existing OCC execution, and deterministic MVCC execution
2. keep both experimental paths available for research and benchmarking
3. add targeted regression cases for conflict-heavy and edge-case state transitions

Tests to add in this phase:

- deterministic MVCC matches sequential execution results for fixed blocks
- OCC behavior remains unchanged on its existing path
- create, destruct, and recreate flows behave correctly across versions
- same-gas commit ties behave deterministically
- transactions that require re-execution still produce deterministic final outcomes

### Recommended Implementation Order

1. MVCC block state
2. snapshot-aware transaction state
3. worker gas exposure from EVM
4. deterministic scheduler
5. end-to-end comparison and regression coverage

## Open Questions

The following remain open and can be refined later:

- exact bit layout for `(gasConsumed, txIndex)`
- the concrete internal representation of per-object version history
- the cleanest way to expose top-level live gas from the EVM without leaking frame-local ambiguity

## Non-Goals For This Document

This document does not yet specify:

- how a transaction pool or candidate transaction set is partitioned into a chain of blocks
- how per-worker gas limits should be used during block construction
- benchmark targets or optimization strategy beyond preserving correctness first
