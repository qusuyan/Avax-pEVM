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

- a `startVersion`, sampled when execution begins
- a `commitVersion`, sampled when the transaction commits

All state reads during execution must resolve against the transaction's fixed `startVersion`. A transaction may only observe values whose version is strictly less than its `startVersion`.

All writes committed by a transaction are tagged with its `commitVersion`.

If validation later determines that a recorded read is no longer the correct predecessor under the transaction's fixed `startVersion`, the transaction aborts and re-executes with a fresh `startVersion`.

## Ordering Model

### Version Order

Each worker version is:

- `Version = (gasConsumed, workerID)`

Versions are totally ordered lexicographically:

1. smaller `gasConsumed` comes first
2. ties are broken by smaller `workerID`

### Intended Ordering Invariant

The central invariant is:

- if transaction `A` starts at a version earlier than transaction `B` commits, then `A` must not observe `B`'s writes during execution

Equivalently:

- execution-time visibility is determined entirely by `startVersion`
- commit-time publication is determined entirely by `commitVersion`
- runtime races must not affect visibility

## Worker Gas Clock

Each worker exposes a monotonic logical gas clock:

- gas consumed by transactions already committed on that worker
- plus the live gas consumed by the currently executing transaction

This is why live inspection of `Contract.Gas` is still necessary. In particular, observing the current transaction's remaining gas allows peer workers to tell when a worker has advanced far enough to safely start its next task early, which is important for end-to-end latency.

However, the scheduler should consume a worker-level monotonic signal, not arbitrary frame-local gas directly.

Conceptually:

- `liveConsumed = txGasLimit - currentTopLevelRemainingGas`
- `workerGasConsumed = committedGas + liveConsumed`

### Requirements

The worker gas clock must be:

- monotonic while a transaction is executing
- stable while the worker is idle
- visible to the executor before task scheduling decisions

## Transaction Lifecycle

### Start Version

When a worker is allowed to schedule a transaction execution task:

1. it waits until its current worker gas clock is the least among all workers
2. ties are broken by worker ID
3. it samples `startVersion`
4. it claims the task
5. it executes the transaction against that fixed snapshot

### Commit Version

When a transaction is ready to commit:

1. the worker again obeys deterministic scheduling rules
2. it samples `commitVersion` from the worker gas clock
3. it publishes the write set into MVCC block state at `commitVersion`

## Snapshot Visibility Rule

During execution, each transaction reads from a fixed snapshot defined by `startVersion`.

For any account field or storage slot:

- the visible value is the newest committed version strictly less than `startVersion`

This is a strict rule. Execution must not perform best-effort reads against the latest visible state at the moment of the read, because that would allow timing races to change whether a transaction succeeds or fails.

## Validation Rule

Validation is predecessor-based.

For each recorded read:

- resolve the newest version strictly less than the transaction's original `startVersion`
- compare that predecessor version against the version observed during execution

Validation succeeds only if every read still resolves to the same predecessor version.

Validation fails if:

- a newly committed write with version less than `startVersion` changes the predecessor visible to the transaction

Validation does not fail merely because:

- a newer write with version greater than or equal to `startVersion` exists

That newer write was never supposed to be visible to the transaction.

## Re-Execution Rule

If validation fails:

- discard the speculative result
- sample a fresh `startVersion`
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
- validation tasks

Scheduling rule:

- a worker may schedule its next task only when its worker gas clock is the least among all workers
- ties are broken by worker ID

This is intended to create a deterministic global progress frontier while still allowing a worker to start early once peer progress has advanced far enough.

## Driver Rules

For task 1, the driver should support:

- worker-scoped gas clock sampling
- `startVersion` assignment
- `commitVersion` assignment
- deterministic interaction with the MVCC block state

The broader change from block-wide gas admission to per-worker gas admission is intentionally left to later work.

## Correctness Summary

This design aims to guarantee:

- execution reads are deterministic because they are snapshot-bounded
- commit order is deterministic because versions are deterministic
- validation is deterministic because it checks predecessor visibility under the original snapshot
- re-execution is deterministic because failed transactions restart under a fresh deterministic snapshot

Together, these properties make the final accepted execution equivalent to a deterministic serialization by version order.

## Open Questions

The following remain open and can be refined later:

- exact bit layout for `(gasConsumed, workerID)`
- exact sampling point for `startVersion` relative to task fetch
- exact sampling point for `commitVersion`
- whether validation and commit are combined or remain separate scheduling stages
- the concrete internal representation of per-object version history
- the cleanest way to expose top-level live gas from the EVM without leaking frame-local ambiguity

## Non-Goals For This Document

This document does not yet specify:

- how a transaction pool or candidate transaction set is partitioned into a chain of blocks
- how per-worker gas limits should be used during block construction
- benchmark targets or optimization strategy beyond preserving correctness first
