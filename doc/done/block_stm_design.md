# BlockSTM Executor Design

## Status

Draft design for the research `BlockSTM` executor variant tracked in
`paper/TODO.md`. The first implementation is intentionally narrow: it should run
only with `BaseTxnState` and should panic if a balance `Delta` reaches
`CommitTxn`.

The executor is a comparison baseline for the paper evaluation, not the default
deterministic executor.

## Goal

Add a fourth executor under `graft/coreth/core/parallel/blockexecutor/` that
implements BlockSTM-style speculative execution:

- execute transactions in parallel against a multi-version in-block state
- publish each successful execution attempt immediately
- validate read sets separately
- abort and re-execute transactions whose reads changed
- commit the final block result in transaction order

The implementation should be small enough to maintain in-tree and close enough
to the paper baseline to support the end-to-end comparison figures.

## Non-Goals

The first implementation does not need to:

- support `DeltaTxnState`
- merge commutative balance deltas
- use per-worker gas admission
- use the deterministic gas-clock scheduler
- bridge to the Aptos Rust implementation

The important first milestone is a correct native Go BlockSTM baseline over
absolute writes.

## Why This Needs A Different MVCC

The existing deterministic MVCC block state is append-oriented. Its histories
expect versions to be appended in increasing order, which matches the
deterministic executor because commit versions are published in scheduler order.

BlockSTM has a different publication model:

- a transaction publishes speculative writes as soon as execution finishes
- a later incarnation of the same transaction overwrites the prior incarnation
- a failed validation converts that transaction's writes into `ESTIMATE` markers
- a re-execution may remove keys that the previous incarnation wrote
- readers below a later transaction index may encounter an estimate and must
  wait for, or depend on, the producing transaction

So BlockSTM needs an MVCC that is not append-only. Each key's version history
must support ordered insert, replacement, removal, and estimate markers by
transaction index.

The sample implementation in `parallel-exec` shows this shape:

- `parallel-exec/src/vm/block_stm.rs`
- `parallel-exec/src/version_store/multi_version.rs`

In that implementation, each key maps to a sorted list of `(txnID, entry)`.
`entry` is either a concrete version tagged by incarnation or an `Estimate`.
Publishing a new incarnation overwrites the same `txnID` entry. Aborting a
transaction replaces its entries with estimates. Re-executing updates the list
and removes keys no longer written by that transaction.

## Transaction State Scope

The first BlockSTM executor should force `BaseTxnState`.

`BaseTxnState` materializes balance writes as absolute `SET` values, which makes
BlockSTM validation ordinary read-version validation. `DeltaTxnState` changes
that contract: a balance write may be a relative delta whose final value depends
on aggregation with other versions. That interacts poorly with BlockSTM's
incarnation and estimate machinery, and it is not needed for the baseline figure
where BlockSTM is intentionally "fee-burn on / no lazy-delta."

Implementation rule:

- the BlockSTM factory should construct its runtime with
  `NewParallelBaseTxnState`
- the BlockSTM commit path should inspect the write set before publication and
  panic if any balance write has `Kind == BalanceWriteDelta`

That panic is deliberately loud. Seeing a delta in this executor means the
baseline was configured incorrectly and the evaluation would no longer mean
"BlockSTM without lazy-delta."

## Proposed Components

### Executor Type

Add:

- `ExecutorTypeBlockSTM = "block-stm"`
- `NewBlockSTMExecutorFactory(...)`
- `BlockSTMExecutor`

The factory should build a runtime with a BlockSTM-specific block state and
`BaseTxnState`, then use a shared block gas admission policy. The executor should
share as much of `executorCore` as possible for parsing, worker EVM management,
receipt construction, gas accounting, and final writeback.

### Scheduler

The scheduler maintains per-transaction metadata:

- incarnation number
- status: ready, executing, executed, aborting
- dependent transaction indexes blocked on an estimate

It also maintains two cursors:

- `executionIdx`, the next transaction index to try executing
- `validationIdx`, the next transaction index to try validating

Workers repeatedly claim one task:

1. Prefer validation work when a transaction is executed and ready.
2. Otherwise claim the next executable transaction.
3. Stop when both cursors have passed the block and no active task remains.

On validation failure:

1. atomically move the transaction to aborting
2. convert its published writes into estimates
3. increment its incarnation
4. make it ready for re-execution
5. lower the execution and validation cursors as needed

On execution reading an estimate from a prior transaction:

1. add the current transaction as a dependent of the prior transaction
2. mark the current transaction aborting/blocked
3. resume it after the prior transaction publishes a concrete incarnation

The `parallel-exec/` scheduler is a direct reference for these state transitions.

### BlockSTM MVCC Block State

Add a new block state rather than reusing `StateDBMVCCBlockState` directly.
A useful working name is `StateDBBlockSTMBlockState`.

Per object key, store a mutable ordered history:

```text
key -> [(txIndex, entry)]

entry =
  Version { incarnation, value }
  Estimate
```

The key space should match the existing parallel state granularity:

- account existence
- balance
- nonce
- code hash
- code
- extra
- storage slot

Required operations:

- `Record(txIndex, incarnation, readSet, writeSet) didNotWriteNewKeys`
- `ConvertWritesToEstimates(txIndex) highestIncarnation`
- `ValidateReadSet(txIndex) bool`
- `Read(txIndex, key) (value, version) | estimate dependency`
- `Finalize() final write set`

Unlike the deterministic MVCC, the read version is transaction index based:
transaction `i` reads the newest concrete version with `txIndex < i`. If the
newest relevant predecessor is an estimate, the read reports the dependency
instead of returning a value.

### Read-Set Validation

Each execution records the version observed for every read. A version should
identify enough information to distinguish re-executions:

```text
observedVersion = (txIndex, incarnation)
```

Committed baseline reads use the existing committed sentinel.

Validation re-reads each recorded key at the validating transaction's index and
compares the observed version. A mismatch aborts the transaction.

### Write Publication

When an execution attempt succeeds:

1. reject deltas with the loud panic described above
2. publish concrete versions for every written key
3. remove stale keys from the previous incarnation's write set
4. record the new read set
5. notify the scheduler whether the attempt wrote any keys not present in the
   previous incarnation

The stale-key removal is the reason the MVCC cannot be append-only. If
incarnation 0 wrote key `A` and incarnation 1 does not, readers must stop seeing
transaction `i` as a writer of `A`.

### Estimates

When validation fails, the block state should replace each key written by the
failed incarnation with an estimate marker. This preserves the fact that later
transactions may have read through transaction `i`, but prevents them from using
a value that is known stale.

A later read that encounters an estimate for transaction `j < i` should return a
typed dependency error. The executor catches that error and asks the scheduler
to block transaction `i` behind `j`.

## Commit And Finalization

BlockSTM publishes speculative versions during execution, but the underlying
`StateDB` should still be mutated only once the executor has completed all
transactions.

Finalization should:

1. assert there are no remaining estimates
2. walk every per-key history
3. choose the newest concrete version by transaction index
4. apply the resulting absolute write to the underlying `StateDB`
5. append logs and preimages in transaction order

For the first implementation, finalization should reject or panic on any
`BalanceWriteDelta`. Supporting deltas belongs to a separate design because it
requires defining how incarnation replacement interacts with delta aggregation.

## Integration Points

Expected file touch points:

- `graft/coreth/core/parallel/blockexecutor/executor.go`
  - add the executor type and factory dispatch
- `graft/coreth/core/parallel/blockexecutor/block_stm_executor.go`
  - implement the worker loop and scheduler interactions
- `graft/coreth/core/parallel/statedb_block_stm_block_state.go`
  - implement mutable transaction-index MVCC
- `graft/coreth/core/parallel/blockexecutor_runtime.go`
  - add a builder path that forces `BaseTxnState` for BlockSTM
- `graft/coreth/core/parallel/*_test.go`
  - add MVCC and executor correctness tests

The implementation should reuse existing read/write-set structures wherever
possible. The new code should be in the version publication and scheduler
machinery, not in a duplicate StateDB overlay.

## Test Plan

Unit tests:

- version history ordered insert and replacement
- stale-key removal across incarnations
- estimate creation and dependency errors
- read-set validation detects changed predecessor versions
- finalization rejects remaining estimates
- finalization panics on `BalanceWriteDelta`

Executor tests:

- conflict-free transactions execute in parallel and match serial state
- read-after-write conflict triggers re-execution
- failed incarnation with a removed write key stops affecting later reads
- estimate dependency blocks and resumes a later transaction
- repeated runs produce identical receipts and state roots

Evaluation smoke test:

- run the existing macrobench harness with `--executor block-stm` and
  `--txn-state base`
- reject configurations that request `--txn-state delta`

## Open Questions

- Should the BlockSTM block state implement the existing `BlockState` interface
  directly, or expose BlockSTM-specific `Record` / `ConvertWritesToEstimates`
  methods behind a narrower internal interface?
- Should validation prioritize lower transaction indexes exactly as the sample
  does, or should we add a bounded backoff to reduce busy waiting under heavy
  estimate churn?
- How much of the existing validation/commit gas measurement should be wired
  into BlockSTM for the paper baseline?
