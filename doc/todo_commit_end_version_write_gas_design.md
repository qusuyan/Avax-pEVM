# TODO: Commit-End Version Write-Gas Accounting Design

## Status

TODO. The deterministic executor currently assigns zero scheduler gas to the transaction commit write path.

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

## Future Design

A more precise design can reintroduce commit-path scheduler gas by computing the commit end version before publishing the write set.

Sketch:

1. Inspect the transaction write set before publication.
2. Compute the total scheduler gas for all commit work that will be performed.
3. Derive the commit-end gas/version from current worker gas plus that total.
4. Publish every write using the commit-end version, not the commit-start version.
5. Advance the worker gas consistently with the precomputed amount.
6. Publish commit completion metadata only after the entire write set, logs, and preimages are visible.

This preserves the visibility invariant because concurrent readers with snapshots lower than the commit-end version will not expect to see those writes, and readers with snapshots at or above the commit-end version should only become valid after publication is complete.

## Open Questions

- Should logs and preimages be included in the precomputed end-version gas, or should only state writes affect object versions?
- Should commit gas be charged in one aggregate bump before publication, after publication, or split into a reserved end-version plus final gas bump?
- How should failed commit attempts handle reserved gas/version space?
- Should the precomputed write-set cost reuse `StateAccessGasPricer`, or should it use a separate commit-end-version pricer with stricter determinism requirements?
- Do last-writer-wins and MVCC block states need different publication barriers or can they share one commit-version reservation API?
