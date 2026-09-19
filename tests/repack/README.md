# Repack Tooling

This package provides an isolated offline repacking path for part 2.

It currently includes:

- a common candidate and metadata model
- a `sequential_fill` packing policy baseline
- a `conflict_aware` packing policy implementing the queue-based greedy design
- a reusable `TxnBatchBuilder` with pluggable transaction-stream assemblers
- an offline `pack` command for fair policy comparison over the same input block range
- helpers to build valid executable blocks from packed transaction groups
- helpers to serialize packed blocks into the same height-keyed LevelDB format used by `tests/reexecute`

The intent is to keep repacking logic independent from the production miner path.

## Current Slice

The current implementation is designed for synthetic and offline workflows first:

- compare `sequential_fill` vs `conflict_aware` on the same transaction stream
- derive speculative gas/read/write metadata by executing transactions against a snapshot-backed chain state
- materialize packed plans into block sequences using a chain-backed assembler
- hand off any replay of serialized block sequences to the existing `tests/reexecute` tooling

The next iteration can refine the speculative execution path and real historical block workflows without changing the policy interfaces.

## Emission And Max Age

Every transaction carries the source block it came from (`Candidate.BatchID`).
`-lookahead-batches` (`Constraints.LookaheadBatches`, a legacy name for what is
really a max age; call it `L`) bounds how long a deferred transaction may wait
in pending: at `EndTxnBatch(H)`, if any pending transaction's source block is
`<= H + 1 - L`, the builder replays the whole pending queue into the current
block, stale and young entries alike, force-sealing the current block only when
it declined a stale entry, until no pending transaction that old remains.
The block a stale transaction lands in is an ordinary current block: it stays
open and keeps filling from later batches. A boundary at which nothing is that
old does no work. See `doc/done/max_age_emission_design.md`.

That is `-emission maxage`, the default (`EmissionMaxAge` via `SetEmissionMode`
/ `ReplayOptions.Emission`): only deferred transactions age, and the current
block's own transactions never trigger a seal, so a block may span more than
`L` source blocks. `-emission maxage-all` ages the current block's transactions
too and force-seals it once it holds one that old, so every transaction from
block `B` is sealed before any transaction from block `B + L` is offered to the
policy.

`EmittedBlock.Forced` marks blocks force-sealed at a boundary flush (any
mode) or at `Finish`, as opposed to blocks the policy sealed naturally when they
filled.

The original barrier is still available for comparison: `-emission lookahead`
(`EmissionLookahead` via `SetEmissionMode` / `ReplayOptions.Emission`)
force-drains the open block and the whole pending queue every `L`-th source
block regardless of age, leaving the last under-filled block open. The
microbench instead uses per-batch emission with a TTL drop
(`SetPerBatchEmission`).

## Pending Replay And Drain Semantics

`TxnBatchBuilder` uses these helpers:

- `replayPending`: retries the entire pending queue in full passes. It
  stops when a full pass makes no progress. Progress means either a pending tx
  gets included or replay causes a block emission. This helper does not force
  emission of a partial current block.
- `flushOlderThan`: the max-age boundary flush described above (whole-queue
  replay one block at a time, force-seal only while something stale is still in
  scope, then leave the current block open).
- `drainLookaheadBoundary`: the lookahead barrier action, the `Finish()` drain
  without the tail seal.
- `drainCurrentAndPending` / `drainFiller`: the `Finish()` drains. They
  alternate pending replay with force-seals until pending is empty (best
  effort, see below).

In normal `ProcessTx` flow, pending replay happens without forcing a partial
block emission.

`Finish()` performs a best-effort drain. If some entries are permanently not
includable under policy constraints, they may remain in the pending queue.

## Filler Source

The builder can top off the blocks it force-emits from a `FillerSource`
(`TxnBatchBuilder.SetFillerSource`, `filler.go`): an interface that hands the
builder filler transactions standing in for the rest of a mempool. Right before
the builder force-emits a non-empty block (max-age flush, lookahead barrier,
`Finish`, per-batch emission), it pulls fillers from the source one at a time
and offers each to that block through the same observe-and-push path a
deferred transaction takes, until the source runs out or the policy seals the
block. Placed fillers are consumed; declined ones are handed back after the
fill, and the source decides whether to keep them for a later forced block or
drop them. Whether a filler fits is the policy's decision alone,
exactly as for a stream transaction: the builder applies no gas rule of its
own, so a filler the policy admits by widening the block widens it. Blocks the
policy seals by itself are not topped off, empty blocks are
never filled, and fillers never enter the pending queue, the capture, or the tx
log. A block sealed during a fill is still `Forced`. See
`doc/done/filler_injection_design.md`.

`pack -filler-ratio <p>` (`repack.sh -l/--filler-ratio "<p> <p> ..."`, one
full sweep per value, each under `<output>/filler-<p>/`; use plain decimals
such as `0.5 1 2`, since the value names the directory) attaches the one
source there is, `ReplicaFillerSource` (`replica_filler_source.go`,
`doc/done/filler_generation_design.md`): replicas of the run's own input
transactions, read from the same block directory, in whole passes over the
range while a whole unit of `p` remains and a last pass thinned to the
fraction, so the source can supply about `p` fillers per stream transaction. It is a forward
cursor that never re-offers: a declined replica is dropped. `p` caps the
supply; how much is used depends on the free room in forced blocks, and at
the configurations with many forced blocks a small `p` runs dry before the
range ends (see the design doc's "Supply and demand"). `-filler-seed` seeds
the draws a fractional `p` makes. `-filler-ratio` cannot be combined with
`-candidate-dump`. With no source (the default, `p = 0`), emitted blocks and
every existing output are unchanged.

`summary.json` carries `packed_filler_tx_count`, `packed_filler_gas` (scheduler
gas, like `packed_total_gas`) and `average_stream_utilization`, plus, when a
source was attached, a `filler_source` object with the source's own counters
(ratio, seed, passes, scanned, offered, placed, declined, max_walk, exhausted,
exhausted_at_source_height); `ibp.csv`
carries `filler_tx_count`, `filler_gas` and `stream_utilization`, appended last.
The existing figures keep describing whole blocks, fillers included. Stream
utilization removes the fillers' gas from each block's numerator and equals the
total when there are no fillers. Analyses that filter on `forced == 0` discard
exactly the blocks fillers top off.

## Per-Transaction Log

`pack -txlog-file <path>` (`repack.sh -t/--txlog`, which writes `txlog.csv`
next to `ibp.csv`) streams one CSV row per packed transaction as its block is
emitted, so rows are grouped by emitted block in packed order. Filler
transactions are not logged. Columns:

| column           | meaning                                                                 |
|------------------|-------------------------------------------------------------------------|
| `src_height`     | source block the transaction came from (`Candidate.BatchID`)             |
| `src_index`      | its position in that source block                                        |
| `arrival_height` | height of the candidate block under construction when it was first seen |
| `sched_gas`      | gas the policy reserved for placement (receipt gas plus 2300 stipend headroom per value-transferring call) |
| `block_height`   | emitted block it was placed in                                           |
| `worker`         | worker queue of its execution placement                                  |
| `start_gas`      | start-gas position of its execution placement (in `sched_gas` units)     |

`block_height - arrival_height` is how many blocks a transaction was deferred
through the pending queue. Gas refunds are disabled on the
C-chain since Apricot Phase 1, so `sched_gas` is also what the executor's
per-worker clock advances by when it runs the transaction, less any unspent
stipend headroom. The file has one row per source transaction, so it is
opt-in.

## Emitted Tx Ordering

`PackedBlock.Txs` carries policy placement metadata (worker/start-gas/end-gas),
and emitted blocks are materialized in that policy order. The builder validates
both transaction count and emitted transaction order against the packed block
before returning an emitted block.
