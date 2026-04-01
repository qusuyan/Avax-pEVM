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

## Current Risk Areas

- retry correctness when a block is emitted before current-tx inclusion
- keeping policy state and builder state aligned across flush/retry boundaries
- preserving deterministic ordering when replaying the pending queue
- avoiding accidental double execution / double commit of the current tx
