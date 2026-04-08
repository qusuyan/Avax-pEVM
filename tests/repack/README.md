# Repack Tooling

This package provides an isolated offline repacking path for part 2.

It currently includes:

- a common candidate and metadata model
- a `sequential_fill` packing policy baseline
- a `conflict_aware` packing policy implementing the queue-based greedy design
- an offline `pack` command for fair policy comparison over the same input block range
- helpers to build valid synthetic blocks from packed transaction groups
- helpers to serialize packed blocks into the same height-keyed LevelDB format used by `tests/reexecute`

The intent is to keep repacking logic independent from the production miner path.

## Current Slice

The current implementation is designed for synthetic and offline workflows first:

- compare `sequential_fill` vs `conflict_aware` on the same transaction stream
- derive speculative gas/read/write metadata by executing transactions against a snapshot-backed chain state
- materialize packed plans into block sequences using `core.GenerateChain`
- hand off any replay of serialized block sequences to the existing `tests/reexecute` tooling

The next iteration can refine the speculative execution path and real historical block workflows without changing the policy interfaces.

## Pending Replay And Drain Semantics

`RepackBuilder` uses two related helpers:

- `replayPendingFully`: retries the entire pending queue in full passes. It
  stops when a full pass makes no progress. Progress means either a pending tx
  gets included or replay causes a block emission. This helper does not force
  emission of a partial current block.
- `drainCurrentAndPending`: force-emits policy current work, then runs
  `replayPendingFully`, and repeats while replay still makes progress. This is
  used for aggressive flushing at lookahead boundaries and `Finish()`.

In normal `ProcessTx` flow, pending replay happens without forcing a partial
block emission.

`Finish()` performs a best-effort drain. If some entries are permanently not
includable under policy constraints, they may remain in the pending queue.

## Known Limitation: Emitted Tx Ordering

`PackedBlock.Txs` carries policy placement metadata (worker/start-gas/end-gas),
but emitted blocks are currently materialized from builder execution/commit
order. We validate emitted tx count against policy-packed tx count, but we do
not yet reorder emitted transactions to match policy placement order.
