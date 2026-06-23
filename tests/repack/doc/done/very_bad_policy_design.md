# Very Bad Packing Policy Design

Status: implemented
Scope: `tests/repack` policy registry, builder pending replay, and focused
policy tests.

## 1. Goal

Add a deliberately bad but still rational block-packing policy named
`very_bad`.

The policy should behave like an incentive-driven block builder in one important
way: it still tries to consume as much block gas as possible. Its badness comes
from content selection, not from refusing capacity. Among available choices, it
prioritizes transactions that create conflicts with transactions already placed
in the current block. That intentionally lowers useful parallelism while keeping
the block builder economically plausible.

## 2. Non-Goals

- Do not build intentionally empty or singleton-only blocks.
- Do not create invalid transactions, invalid block state transitions, or
  intentionally failing schedules.
- Do not change consensus semantics, receipt ordering, sender nonce ordering, or
  replay materialization.
- Do not emit a prebuilt deterministic-executor schedule. The policy output is a
  normal source-order lane and downstream code may use the executor's algorithmic
  scheduling.

## 3. Policy Name

Register the policy as:

```text
very_bad
```

`NewPolicyByName("very_bad", constraints)` constructs it, so existing commands
can select it through the same `-policy` path as `sequential_fill`,
`conflict_aware`, and the `cw_*` policies.

## 4. Conflict Priority

For a candidate transaction `c` and a transaction `p` already placed in the
current block, this policy only counts read-after-write (RAW) conflicts:

```text
c.ReadSet  overlaps p.WriteSet
```

Write-after-read (WAR) and write-after-write (WAW) overlaps are intentionally
ignored. Under multi-versioned storage (present in every executor), a
transaction reads the version of a key as of its own commit position, so a
later candidate's write is never observed by an already-placed transaction. WAR
and WAW therefore create no real incoming dependency for the candidate and do
not contribute to the RAW chain depth this policy is trying to maximize.

The policy treats this as a binary predicate: the candidate either has at least
one RAW conflict with the current block or it does not. We do not need a numeric
conflict score for admission.

The first transaction in a block necessarily has no RAW conflict because the
block is empty. It is included immediately.

## 5. First-Pass Admission vs. Pending Retry

The policy treats a transaction differently the first time it is observed on the
stream versus when it is re-offered from the pending queue at a batch boundary.
Rather than have the policy track which sequences it has already deferred, the
two cases are split across two entry points:

- `PushCandidate(cand)` — a fresh stream observation.
- `RetryPushCandidate(cand)` — a boundary re-offer of a candidate that was
  previously deferred, exposed through an optional interface (see §6). Policies
  that do not implement it are simply never asked to retry.

`PushCandidate` (first-pass) rules:

1. If the current block is empty, include the candidate.
2. If the candidate has a RAW conflict with the current block, try to include it.
3. Otherwise (RAW-clean, non-empty block), defer it to pending.

`RetryPushCandidate` rule:

4. Try to include the candidate even if it still has no RAW conflict; defer
   again only if it does not fit the current block.

This makes the policy prefer RAW-dependent content on the stream without
sacrificing block fill forever: clean transactions wait while a later stream
transaction might still read a key the current block has already written, and
the boundary pre-emit pass (§6) then uses `RetryPushCandidate` to fill remaining
capacity with the clean transactions that were set aside. Splitting the two
cases across methods means the policy never has to remember which candidates it
deferred — the entry point itself is the signal. `Candidate.Sequence` is stable
across first observation and every re-offer, but the policy does not need to
inspect it for this purpose.

## 6. Pending Fill Before Boundary Emit

An incentive-driven builder should not seal a partially filled block while
pending transactions could still fit. Today the emission strategies force-emit
the open block *before* replaying pending (`lookaheadEmission.endBatch` →
`drainCurrentAndPending`, which calls `forceEmitCurrentBlock` first;
`perBatchEmission.endBatch` step 1), so a partially filled block is sealed before
the set-aside RAW-clean transactions get a chance at it. `very_bad` closes that
gap with a new pre-emit fill pass, gated by a single optional interface:

```go
// Presence opts the policy into a pending-fill pass before the boundary
// force-emit, and supplies the re-offer entry point used by that pass
// (the §5 rule-4 path).
type PendingBeforeEmitFiller interface {
    RetryPushCandidate(candidate Candidate) (PushResult, error)
}
```

This is one extension interface resolved by type assertion — folding the opt-in
marker and the retry entry point together, since the pass is meaningless without
a retry method and the retry method is only ever called by the pass. A policy
that does not implement it sees the current behavior unchanged.

`RetryPushCandidate` is used in exactly one situation: **the end-of-block top-off
of the *current* block** — the block that already deferred these candidates and
is about to be sealed. Every other replay re-offers through `PushCandidate`, so
the policy's first-pass admission still applies. The distinguishing rule is "is
this block being filled for the last time before emission, or is it a fresh block
that will keep receiving stream transactions?"

Wiring (all behavior below is gated on the type assertion, so a policy that does
not implement `PendingBeforeEmitFiller` is byte-for-byte unaffected):

- **`replayPending(stopAfterEmit, retry)` takes `retry` explicitly** — it is *not*
  derived from the policy type. `retry=true` re-offers through `RetryPushCandidate`
  (rule 4); `retry=false` through `PushCandidate` (rules 1–3). `retry` is only
  passed `true` by the filler pre-emit top-off.
- **Fresh stream observations use `PushCandidate`** — `ProcessTx` passes
  `retry=false`. Unchanged for all policies.
- **Replay into a *fresh* block uses `PushCandidate`** — the post-emit replay in
  `ProcessTx` (after a mid-stream emit opens a new block) and the next-window
  replay in `perBatchEmission` (step 3) pass `retry=false`. For `very_bad` this
  means the fresh block keeps its conflict-only character: it is seeded by the
  empty-block rule and RAW-clean pending txns re-defer rather than being packed.
- **The end-of-block top-off uses `RetryPushCandidate`** — before the boundary
  `forceEmitCurrentBlock`, a filler policy runs a `replayPending(_, true)` pass
  against the still-open current block (the `drainFiller` branch of
  `drainCurrentAndPending`, and the guarded step in `perBatchEmission.endBatch`).
  It reuses `replayPending`'s dequeue / per-sender promotion loop, so nonce order
  is preserved.
  - At a **lookahead boundary** it runs with `stopAfterEmit=true`: it tops off the
    current block and emits it, but does not cascade — any overflow is left
    pending for a future batch (which tops off the *next* block at its boundary).
  - At **`Finish`** (`flushTail`) there is no further stream to build fresh blocks
    from, so it runs unbounded (`stopAfterEmit=false`) to pack the remaining
    pending into full blocks rather than stranding it or dribbling singletons.

This is the deliberate trade-off: the policy prefers RAW-conflicting content while
building a block, but rather than refuse capacity it fills the leftover space from
pending at the end of the block (yielding fewer conflicts but shorter execution
for those tail txns). The oversized-singleton widening (§7) guarantees a fresh
block always admits a singleton, so pending always drains and replay never stalls.

The pre-emit top-off needs no conflict ranking: a transaction reaches pending
precisely because it was RAW-clean when first observed, so the top-off is a pure
capacity-fill step — retry in existing pending-queue order and include whatever
fits. This keeps the policy's shape simple:

- first-pass stream admission (and fresh-block replay) prefers RAW-conflicting txns
- end-of-block top-off uses pending transactions to avoid wasting remaining gas

### 6.1 Same-Sender Promotion on Inclusion (not implemented; future note)

This subsection describes a possible future builder tweak; it is **not** part of
the current implementation.

`replayPending` already promotes a sender's next pending transaction the moment
its predecessor is placed (`b.pending.placed(sender)`), and the same pass picks
the successor up — so within replay, an included transaction's same-sender
successors are retried immediately rather than stranded. The only path missing
this is the direct `ProcessTx` include: a transaction included there does not
retry an already-pending same-sender successor until the next replay. Closing
that gap (after a direct include, try the sender's promoted successor into the
same block, enqueue at the tail only if it does not fit) would be a small
builder-side improvement reusing the existing promotion logic. It is not
load-bearing for this deliberately-bad policy and would apply to all policies
uniformly, so it is left out of this change. `ProcessTx` is unchanged.

## 7. Gas Limit And Oversized Singletons

Admission follows `sequential_fill`-style gas behavior:

- Use `tx.Gas()` as the reservation check.
- Use `Metadata.EffectiveGas(tx.Gas())` for consumed queue gas.
- If the candidate should be included but does not fit in the non-empty current
  block, emit the current block and retry the candidate later.
- If the candidate should be included in an empty block and `tx.Gas()` exceeds
  the configured gas limit, widen the current block's `PackedBlock.GasLimit` to
  `tx.Gas()` so the oversized singleton can fit.

This prevents large transactions from deadlocking the pending queue while keeping
normal full-block emission behavior.

## 8. Placement And Metrics

`very_bad` uses one sequential lane:

```go
PackedTx{
    Candidate: cand,
    Execute: Placement{
        WorkerID: 0,
        StartGas: usedGasBeforeTx,
        EndGas:   usedGasBeforeTx + cand.Metadata.EffectiveGas(cand.Tx.Gas()),
    },
}
```

`Validate` remains zero-valued and the emitted schedule is nil.

`QueueGasUsed` contains one value: the total consumed gas in worker 0. All
RAW-chain metrics — `LongestChain` (depth), `LongestGasChain`, and
`LongestTimeChain` — are tracked exactly as `sequential_fill` does, carrying over
its `lastWriterDepth` / `lastWriterGas` / `lastWriterTime` bookkeeping, so IBP and
critical-path diagnostics stay meaningful (and, by design, show low parallelism).

`NumWorkers()` returns `1`, because this policy intentionally emits a single
source-order lane.

## 9. Tests

Planned coverage:

- first transaction is included even though it has no possible conflict
- first-pass RAW-clean transaction is deferred while a later RAW-conflicting
  transaction is included
- `PushCandidate` defers a RAW-clean candidate (rule 3) while
  `RetryPushCandidate` includes the same candidate (rule 4) when it fits,
  exercised directly on the policy with no builder involved
- the end-of-block top-off pulls pending into the current block and emits it
  full at a lookahead boundary, so no under-filled block is sealed while pending
  could still fill it (guards the §2 non-goal against singleton blocks)
- the top-off does not cascade: when the current block fills, the overflow is left
  pending for a future batch rather than seeded into a fresh block
- **replay into a fresh block uses first-pass admission** — after a mid-stream
  emit, a RAW-clean pending transaction re-defers (the fresh block keeps its
  conflict-only character) instead of being packed by `RetryPushCandidate`; this
  is the decisive guard for the retry scoping
- WAR and WAW overlaps do not count as conflicts for first-pass admission
- oversized singleton behavior matches the sequential-fill style
- the `perBatchEmission` path tops off before the per-batch force-emit and the
  overflow respects the one-block-per-window service cap
- registry construction through `NewPolicyByName("very_bad", constraints)`

Regression coverage guaranteeing the change does not touch other policies:

- `sequential_fill`, `conflict_aware`, `cross_worker_conflict`, and the tunable
  `cw_*` policies do **not** satisfy `PendingBeforeEmitFiller` (type-assertion
  test), so every new builder branch is skipped for them.
- a non-filler policy driven through `ProcessTx` / `EndTxnBatch` / `Finish`
  produces the same emitted blocks, pending state, and force-emit count as before
  the hook (covered by the existing builder suite, which must pass unchanged), and
  its pending replay is never offered `RetryPushCandidate`.
