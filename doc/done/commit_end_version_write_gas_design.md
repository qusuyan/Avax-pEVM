# Commit-End Version Write-Gas Accounting Design

## Status

Design ready for implementation. The deterministic executor currently assigns zero scheduler gas to the transaction commit write path.

This is intentionally conservative. It avoids publishing writes at a version derived from the worker gas observed at commit start while commit-time write publication is still in progress.

## Bug Being Avoided

Commit applies a transaction's write set incrementally:

- account lifecycle writes
- balance, nonce, code, code-hash, extra-data writes
- storage writes
- logs
- preimages

If commit charges worker gas while applying those writes, then the worker's live gas can advance before the full write set is visible. A different worker can execute a later-gas transaction concurrently and choose a snapshot/version that should include the committing transaction's writes, but the committing transaction may not have published all of them yet.

That creates a visibility race:

```text
commit starts at gas G
commit publishes some writes
commit charges gas and live worker gas advances to G+N
another transaction starts with snapshot > G
that transaction reads before all G-version writes are published
```

The core invariant we need is:

```text
No transaction should be able to observe a snapshot that logically includes a committing write set until the full write set is visible.
```

## Current Safe Policy

Do not charge scheduler gas on the commit write path.

With zero commit-path gas:

- the worker gas sampled after validation is also the commit-finish gas
- the write version does not lag behind commit-time gas advancement
- commit completion metadata is still published only after `CommitTxn` returns
- validation-read gas remains scheduler-visible
- consensus gas, receipts, fees, and block gas admission are unchanged

The active no-op commit gas helpers are:

- `stateAccessGasMeter.chargeCommitLifecycle`
- `stateAccessGasMeter.chargeCommitWrite`
- `stateAccessGasMeter.chargeCommitLog`
- `stateAccessGasMeter.chargeCommitPreimage`

## Target Design

Reintroduce commit-path scheduler gas by estimating the full commit cost before any part of the write set is published.

The commit ordering is:

1. After execution and validation succeed, inspect the transaction's pending commit payload:
   - write set account lifecycle changes
   - write set field writes
   - storage writes
   - logs
   - preimages
2. Compute the total commit scheduler gas from that payload without mutating block state.
3. Charge that amount of worker gas before publication and derive the transaction's commit version from the charged end gas.
4. Call `commitTx(...)` with the derived commit version.
5. `commitTx(...)` calls `CommitTxn(commitVersion, commitWorkerID)` to publish the write set, logs, and preimages.
6. Publish commit completion metadata only after `CommitTxn(...)` returns successfully.

The key point is that the version passed into `CommitTxn(...)` is the commit-end version, not the worker gas observed at commit start. Every versioned state write from the transaction must be published at that same commit-end version.

This preserves the visibility invariant because concurrent readers with snapshots lower than the commit-end version will not expect to see those writes, and readers with snapshots at or above the commit-end version should only become valid after publication is complete.

## Commit Gas Pricing

Use a simple state-independent pricing policy for the first implementation.

For now, every account lifecycle change and every write published during commit should cost the same scheduler-accounting gas as `SSTORE`.

That means the precomputed commit gas should add one `SSTORE` scheduler cost for each:

- non-empty account lifecycle transition in an `AccountWriteSet`
- balance write
- nonce write
- code write
- code-hash write
- extra-data write
- storage slot write

This intentionally treats all commit writes like storage writes. It is a conservative scheduling signal, not consensus gas, and it does not change receipts, fees, refunds, block gas admission, or EVM opcode gas.

For `chargeCommitLog`, charge by the number of topics in the log. The intended cost is the scheduler-accounting cost for the corresponding LOG opcode shape:

```text
LOG0 for 0 topics
LOG1 for 1 topic
LOG2 for 2 topics
LOG3 for 3 topics
LOG4 for 4 or more topics
```

Equivalently, under the current VM constants this is `params.LogGas + min(topicCount, 4) * params.LogTopicGas`. Log data bytes are not part of this first policy.

For `chargeCommitPreimage`, charge the memory cost of `KECCAK256` for the preimage byte length. The helper name, comment, tests, and formula should agree on "KECCAK256 memory cost".

## Estimation And Publication

Do not charge inside `ApplyWriteSet(...)`, `AddLogs(...)`, or `AddPreimages(...)` while those methods are mutating state. Those helpers can still exist, but commit-end versioning needs a pure estimation path that runs before `CommitTxn(...)`.

Implementation shape:

- Add a pure commit-cost estimator that walks the same payload `CommitTxn(...)` will publish.
- Reuse `StateAccessGasPricer` for the concrete policy above.
- Have `executorCore` charge the aggregate cost once, before calling `commitTx(...)`.
- Pass the derived commit-end `ObjectVersion` into `commitTx(...)`.
- Keep `CommitTxn(...)` responsible for publication only.

The estimator and publisher must count the same objects. For the deterministic executor, mirror MVCC publication behavior exactly from the write set:

- charge lifecycle changes when `writes.lifecycle != lifecycleUndoAbsent`
- charge balance writes even if the account is deleted by the same write set, matching the current merged-balance publication path
- do not charge nonce, code, code-hash, extra-data, or storage writes when the account is deleted by the same write set
- otherwise charge every field/storage write that MVCC publication will append

This avoids intentional overcharging and keeps the commit-end version tied to the writes that are actually published.

The deterministic executor uses MVCC only. This design does not need to support last-writer-wins.

## Progress Bump

Keep the final `AddTopLevelGas(commitWorkerID, 1)` progress bump separate from aggregate commit gas.

That bump is not commit work pricing. It moves the committing worker past the version it just published so the worker can read its own writes after commit finishes. This reduces avoidable validation conflicts when the worker continues executing later transactions.

## Failure Semantics

Commit-cost charging happens before publication, so failures must be boring and deterministic. This scheduler-gas charge advances the worker's top-level gas signal only; it does not consume consensus gas or block gas admission.

If estimation or worker-gas charging fails, `commitTx(...)` must not publish anything.

For the MVCC block state, the estimator should only run once the transaction index and commit payload are known-valid for publication. With valid inputs, `ApplyWriteSet(...)`, `AddLogs(...)`, and `AddPreimages(...)` should not return a recoverable error after partially publishing a write set. Any implementation that introduces a recoverable commit publication error must also introduce a publication barrier or rollback path before enabling commit gas.

Charged version space does not need to be reused after a failed charge or failed commit. Monotonic gaps are acceptable if they are deterministic and no reader can observe metadata claiming the failed transaction committed.

## Implementation Touch Points

Expected code areas:

- `executorCore.commitTx(...)` and its callers, to estimate commit gas before deriving/passing the commit version
- `TxnState` / `BaseTxnState`, to expose or compute the pending commit payload cost without mutating block state
- `StateDBMVCCBlockState.ApplyWriteSet(...)`, to remove commit-time mutation charging once aggregate precharge exists
- `StateDBMVCCBlockState.AddLogs(...)` / `AddPreimages(...)`, for log/preimage estimator parity
- `StateAccessGasPricer` / `defaultStateAccessGasPricer`, to update lifecycle/write/log/preimage pricing to the concrete policy above
- tests for MVCC commit version visibility, commit gas accounting, skipped-write mirroring, log topic pricing, and preimage cost sizing
