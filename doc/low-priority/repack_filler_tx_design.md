# Repack Filler Transaction Design

## Status

Draft design. This is the remaining materialization piece for `doc/done/compact_repacked_chain_design.md`.

## Goal

The repacker already produces a logical `PackedBlock` with per-worker queue gas usage. When a queue is underfilled, summary output can account for the padding, but the emitted chain does not yet contain on-chain work that consumes the empty interval.

Filler transactions make that padding visible to replay by adding deterministic, worker-local transactions that consume planned queue gaps without changing the real workload semantics.

## Requirements

- Filler transactions must never displace real transactions.
- Filler transactions must not introduce cross-worker conflicts.
- Filler accounts and contracts must be deterministic for a given run.
- Filler transactions should make emitted-block replay approximate the logical worker schedule as closely as possible.
- Small residual gaps are acceptable when the remaining gas is below the minimum valid filler transaction size.

## Bootstrap

Before emitting packed workload blocks, the repacked chain should include filler infrastructure:

- one dedicated filler sender per worker
- one dedicated filler contract per worker
- enough sender balance to pay for all expected filler gas

The bootstrap can be a generated block before the first repacked workload block. It should be produced by the same chain-building path used by the repacker so the filler accounts and contracts exist in the repacked state view before normal block materialization starts.

## Filler Contract

The intended filler contract is deliberately tiny:

- its runtime deterministically consumes the provided gas
- it does not read or write shared workload state
- it does not depend on calldata beyond allowing unique transaction hashes if needed

The simplest implementation candidate is a contract that immediately traps or otherwise runs until the call exhausts its gas limit. We should verify the exact gas behavior under the active fork rules before relying on exact padding.

## Per-Block Padding

For each emitted `PackedBlock`:

- compare each worker queue's gas used with the per-worker queue target
- if a queue has a gap, append one or more filler calls for that worker
- assign each filler call to the same worker lane conceptually
- set filler gas limits from the remaining queue gap, subject to minimum valid transaction gas

Filler transactions should be appended only after the policy has finished placing real transactions for the block. They are a materialization layer, not candidates for policy scheduling.

## Nonce And Sender Isolation

Each worker has its own filler sender. This keeps filler nonces independent across workers and avoids serializing all filler calls behind one account.

The builder should track filler sender nonces in emitted-block order. Bootstrap deployment consumes the initial nonce for each filler sender if that sender deploys the worker-local contract.

## Interaction With Reordering

Real transactions are emitted in `PackedBlock.Txs` order. Filler transactions should be inserted in positions that preserve the intended queue layout as closely as possible.

Initial implementation can use a conservative rule:

- emit all real transactions in start-gas order
- append filler transactions after real transactions in deterministic worker order
- record filler gas separately in summary output

A later refinement can interleave filler calls by start-gas interval if replay layout fidelity requires it.

## Open Questions

- What exact filler bytecode gives the most predictable gas exhaustion across the target fork rules?
- Should filler infrastructure be deployed by generated transactions or injected into genesis/state for the research harness?
- How much balance should each filler sender receive, and should the bound be derived from maximum possible padding?
- Should summaries report filler gas separately from logical padding once filler transactions are materialized?
- Do we need interleaved filler placement immediately, or is deterministic append-after-real sufficient for the next experiment?

## Implementation Touchpoints

- extend the repack block assembler with optional filler bootstrap support
- add filler sender/contract metadata to the emitted chain view
- materialize filler receipts and update emitted block gas accounting
- keep real transaction summary metrics separate from filler gas metrics
- add tests for nonce isolation, deterministic block output, and residual gap handling
