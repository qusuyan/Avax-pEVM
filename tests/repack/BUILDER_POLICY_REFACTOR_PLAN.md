# Builder / Policy Refactor Plan

This note captures the current plan for simplifying the offline repack flow.
It is intentionally iterative and should be updated as the design evolves.

## Problem Statement

The current split across `pack/main.go`, `builder.go`, and `policy.go` has
become difficult to reason about because:

- `main.go` coordinates policy decisions, pending replay, and block emission
- `builder.go` owns speculative state, but not the higher-level control flow
- `policy.go` returns `PackedBlock` metadata that is mostly used as glue
  between policy and builder rather than as a first-class domain object
- emitted blocks force deferred transactions to be retried from pending against
  fresh state, which makes state coordination between builder and policy easy
  to get wrong

The main goal of this refactor is to make the builder the orchestration point
so policy and builder cannot drift out of sync.

## Target Ownership

### `main.go`

`main.go` should become a thin driver that:

- reads source transactions in order
- hands each transaction to the builder
- records any emitted concrete block in the summary/output path
- signals source-block boundaries
- asks the builder to finish/drain at the end

`main.go` should not own:

- the pending queue
- policy placement logic
- replay rules after emission
- logic for deciding whether the current tx was committed or deferred

### `builder.go`

`builder.go` should own:

- the `Executor` instance, since the builder is the only component that needs
  to execute or re-execute transactions once the control flow moves there
- the current speculative `BlockState`
- the current in-progress block header / txs / receipts
- the pending queue
- the policy instance
- the "observe -> ask policy -> maybe emit -> drain pending -> commit or defer"
  control flow
- creation of concrete emitted blocks

### `policy.go`

`policy.go` should still own logical transaction ordering within a packed
block.

The important refinement is:

- policy may reorder transactions as long as the final execution is intended to
  preserve the same end-state assumptions
- that means policy should still return a `PackedBlock` describing the tx order
  and per-block gas limit
- builder should consume that `PackedBlock` and materialize the final concrete
  block in exactly the `PackedBlock.Txs` order

So policy is not "just a bool for emit" and `PackedBlock` remains a meaningful
artifact. The simplification goal is instead to stop using `PackedBlock` as a
top-level coordination object in `main.go`, while still preserving it as the
policy's canonical block-ordering result.

## Proposed Per-Tx Flow

For each incoming tx:

1. The builder speculatively executes the tx against the current block state.
2. The builder asks the policy what should happen.
3. If the policy returns an emitted `PackedBlock` for the current logical
   block:
   - the builder finalizes and writes the current block
   - the builder creates a fresh `BlockState`
   - the builder drains the pending queue against the fresh state
4. If the tx is included, the builder commits it into the current speculative
   block state.
5. If the tx is not included, the builder appends it to the pending queue.
6. The builder returns any emitted concrete blocks to `main.go`.

Important invariant:

- a tx must never be committed into the current builder state if policy decided
  to defer it
- after an emitted block, pending transactions must be retried against the new
  `BlockState` before normal ingestion continues

## Pending Queue Rules

The pending queue should move into the builder.

Rules:

- newly deferred txs are appended to the builder-owned pending queue
- after a block emission, the builder retries pending txs against the latest
  current block state
- pending txs are always re-executed before policy decides inclusion
- pending replay order should remain deterministic

## Conflict-Aware Saturation Plan

For `conflict_aware`, we should start emitting a block early once the current
logical block is saturated, rather than waiting only for `EndSourceBlock()` or
`Finish()`.

The concrete plan is:

1. Extend `queueState` with an `isFull bool` field.
2. Initialize every queue with `isFull = false` in `resetCurrent()`.
3. During `pickQueue`, whenever a queue is considered for placement and the
   candidate cannot fit because the queue has reached its gas limit, mark that
   queue's `isFull = true`.
4. If placement succeeds into a queue, do not mark it full.
5. If a later candidate cannot fit in that same queue because remaining gas is
   insufficient, mark it full at that point.
6. Once a queue is marked full, keep it full until `resetCurrent()`.
7. If `pickQueue` cannot find any placement, `PushCandidate` should check
   whether all queues are now marked `isFull`.
8. If all queues are full:
   - return the current `PackedBlock` as `EmittedBlock`
   - return `CandidateIncluded = false`
   - let the builder emit the block, create fresh state, and retry via the
     builder-owned pending queue
9. If not all queues are full:
   - return no emitted block
   - return `CandidateIncluded = false`
   - let the builder place the candidate into pending as usual

This preserves the invariant that:

- `EmittedBlock != nil` and `CandidateIncluded == true` must never happen in
  the same result

And it improves execution efficiency because once every queue is full, keeping
the current logical block open cannot help the current tx or any later tx.

Important nuance:

- `isFull` should be used to capture gas-limit saturation, not generic
  temporary unavailability
- a queue rejected only because of a read/write conflict should not be marked
  full
- oversized tx handling should continue to work with this rule: if a tx can be
  placed into an empty queue by raising the block gas limit to the tx gas
  limit, that queue is not full and the tx can still be included

This means `pickQueue` likely needs to distinguish:

- rejected because of conflict ordering
- rejected because of gas exhaustion

so that only the second case mutates `isFull`.

Current note:

- the current implementation intentionally keeps `isFull` sticky within a
  logical block, even if a later oversized admission raises the block gas
  limit and could make some queues admissible again
- this can cause premature emission, but that is currently accepted as a
  heuristic to reduce repeated speculative execution

## API Direction

The current `Policy` API should likely keep returning a `PackedBlock`, but in a
way that is consumed directly by the builder rather than orchestrated by
`main.go`.

A likely direction is something shaped like:

```go
type PushResult struct {
    EmittedBlock      *PackedBlock
    CandidateIncluded bool
}
```

The builder would interpret this as:

- `EmittedBlock != nil`: materialize the current logical block now, in the
  order defined by `PackedBlock.Txs`
- `CandidateIncluded == true`: the current tx belongs to the builder's current
  speculative block state
- `CandidateIncluded == false`: the current tx goes to the pending queue

This keeps sequencing explicit without losing the actual tx ordering that
policy computed.

Important invariant:

- it should never be the case that `EmittedBlock != nil` and
  `CandidateIncluded == true` in the same `PushResult`
- if policy needs to emit the current block first, the current tx must remain
  deferred and be retried from pending after emission

And a builder entrypoint like:

```go
ProcessTx(tx *types.Transaction, sourceBlock uint64, sequence uint64) ([]*types.Block, error)
```

In the current sequential-only implementation, `ProcessTx` can return multiple
emitted blocks because draining the pending queue after one emission may itself
emit additional blocks.

Possible builder hooks:

- `ProcessTx(...)`
- `EndSourceBlock() ([]*types.Block, error)` when draining pending can emit
  additional blocks
- `Finish() ([]*types.Block, error)` or repeated single-block
  draining

Open question:

- whether `Finish` should emit one block per call or drain fully internally

## What Gets Simpler

If this plan works, we should be able to remove:

- the builder/policy synchronization logic from `main.go`
- the external pending queue in `main.go`
- the "was the current candidate emitted vs merely included in the current
  block?" branching from the top-level driver
- ad hoc coordination of `PackedBlock` in `main.go`

But we should keep:

- `PackedBlock` as the policy-owned description of final tx ordering for each
  emitted logical block
- builder-side materialization that respects that exact order

## Rollout Plan

1. Move pending queue ownership into the builder.
2. Give the builder a single per-tx orchestration method.
3. Route `main.go` through that builder method while preserving current
   behavior.
4. Keep `PackedBlock` as the policy's emitted ordering artifact, but move all
   consumption of that artifact into the builder.
5. Remove stale intermediate glue types / helpers once the builder owns the
   control flow cleanly.

## Tests To Add Or Preserve

- sequential: normal fit without emission
- sequential: flush before current tx, then defer current tx to pending
- sequential: oversized tx starts a larger current block
- pending tx retry after an emitted block
- finish/drain behavior with non-empty pending queue
- conflict-aware: deferred tx is re-executed on fresh state before later
  inclusion
- conflict-aware: non-conflicting txs spread across worker queues in the same
  block
- conflict-aware: read-after-write conflicts force placement onto the same
  queue / later start gas
- conflict-aware: once every queue is gas-saturated, `PushCandidate` emits the
  current block immediately
- conflict-aware: if placement fails due to conflict but at least one queue is
  not gas-saturated, the candidate is deferred without emitting
- conflict-aware: oversized tx can still expand the block gas limit when an
  empty queue exists, and does not falsely mark all queues full

## Current Risk Areas

- retry correctness when a block is emitted before current-tx inclusion
- keeping policy state and builder state aligned across flush/retry boundaries
- preserving deterministic ordering when replaying the pending queue
- avoiding accidental double execution / double commit of the current tx
- making sure `isFull` tracks true saturation rather than becoming a sticky
  proxy for any failed placement

## TODOs

- Padding is currently only an accounting concept in `summary.go`; we do not
  yet materialize any on-chain padding transactions in emitted repacked blocks.
- If we need padding to preserve scheduling order during actual execution, the
  builder/policy pipeline will need a way to insert explicit padding
  transactions into emitted blocks.
- One likely approach is to introduce a synthetic transaction that deploys or
  calls a dedicated smart contract purely for gas consumption, so the padding
  becomes part of the concrete repacked block rather than just summary
  metadata.
- When implementing that, we should decide whether padding is owned by policy
  (as part of `PackedBlock` ordering) or injected by the builder during final
  materialization.
