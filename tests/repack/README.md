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

`pack -filler-p <p>` (`repack.sh -l/--filler-p "<p> <p> ..."`, one full sweep
per value, each under `<output>/filler-<control>-<p>/`; use plain decimals or
integers, since the value names the directory; the script's default list is a
ratio sweep) attaches the one source there is, `ReplicaFillerSource`
(`replica_filler_source.go`, `doc/done/filler_generation_design.md`):
replicas of the run's own input transactions, read from the same block
directory as a forward cursor that never re-offers (a declined replica is
dropped). What `p` limits is chosen by `-filler-control`
(`repack.sh -m/--filler-control`):

- `ratio` (default): `p` is the filler supply as a multiple of the stream,
  offered in whole passes over the range while a whole unit of `p` remains
  and a last pass thinned to the fraction (`-filler-seed` seeds those draws).
  Declined fillers consume supply, so at configurations with many forced
  blocks the supply runs dry before the range ends and the run is
  front-loaded (see the design doc's "Supply and demand").
- `count`: `p` is an integer cap on placed fillers (the seed is unused). The
  range is cycled as often as needed and declines do not consume the cap, so
  the run places exactly `p` fillers unless the forced blocks cannot take
  that many. A fill in which a whole pass is handed out with nothing placed
  is ended, so a policy that declines everything cannot spin the source. The
  script refuses non-integer values under this control up front.

`-filler-p` cannot be combined with `-candidate-dump`. With no source (the
default, `p = 0`), emitted blocks and every existing output are unchanged.

`summary.json` reports IBP both by transaction count (`average_ibp`,
`aggregate_ibp`, `total_longest_chain`, `max_longest_chain`) and weighted by
scheduler gas (`average_ibp_gas`, `aggregate_ibp_gas`,
`total_longest_gas_chain`, `max_longest_gas_chain`; the per-block `ibp_gas`
column of `ibp.csv`, averaged and aggregated the same way). It also carries
`packed_filler_tx_count`, `packed_filler_gas` (scheduler
gas, like `packed_total_gas`), `packed_filler_gas_used` and
`packed_total_gas_used` (receipt gas: the fillers' and all emitted blocks',
so their ratio is the fillers' share of executed gas), `filler_passes` and
`average_stream_utilization`, plus, when a
source was attached, a `filler_source` object with the source's own counters
(control, p, seed, passes, scanned, offered, placed, declined, max_walk,
starved_fills, exhausted, exhausted_at_source_height); `ibp.csv`
carries `filler_tx_count`, `filler_gas` and `stream_utilization`, appended last.
The existing figures keep describing whole blocks, fillers included. Stream
utilization removes the fillers' gas from each block's numerator and equals the
total when there are no fillers. Analyses that filter on `forced == 0` discard
exactly the blocks fillers top off.

## Dependency DAG

`pack -emit-dag` (`repack.sh -g/--emit-dag`) makes the builder derive, for
every emitted block, the read-after-write dependency graph of its transactions
(`BuildDependencyDAG`, `dag.go`): node `b` is the transaction at index `b` of
the final block, and for every key `b` reads there is an edge from the last
absolute writer of that key before `b` and from every commutative
balance-delta writer after it (deltas fold on the last absolute value, so a
reader needs all of them). Earlier absolute writers, write-after-read and
write-after-write pairs get no edge, since the MVCC block state resolves a
transaction's reads to the highest lower index only. It is built in
`TxnBatchBuilder.emitPackedBlock` from the same access sets the policies pack
with, so every policy produces one.

The DAG is reported on `EmittedBlock.DependencyDAG` and stored by
`LevelDBBlockWriter` next to the block and schedule, under
`dag/<bigEndian height>` (`tests/reexecute/dag.go`: `DAGKey`,
`EncodeDependencyDAG`, `DecodeDependencyDAG`), in the same batch as the
block; `CreateBlockChanFromLevelDB` returns it as `BlockResult.DAGBytes`.
It is the input of the informed executor (`doc/done/informed_executor_todo.md`).

With the flag on, `summary.json` carries a `dependency_dag` object
(`blocks`, `total_edges`, `average_edges_per_tx`, `max_in_degree`,
`total_longest_path`, `max_longest_path`) and `ibp.csv` three more columns,
appended last: `dag_edges`, `dag_max_in_degree`, `dag_longest_path`. The
DAG's longest path is the counterpart of `longest_chain` and follows the
same last-writer rule, so the two are equal for cross-worker blocks.
`sequential_fill` and `very_bad` ignore commutative delta writers in their
chains, so for them the path is never smaller and exceeds the chain only
when a read's deltas since the last absolute write sit deeper than that
writer. The flag is off by default; without it no DAG is built or stored
and every output is unchanged.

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
| `sched_gas`      | gas the transaction counts for against a gas limit (receipt gas plus 2300 stipend headroom per value-transferring call) |
| `block_height`   | emitted block it was placed in                                           |
| `worker`         | worker queue of its execution placement                                  |
| `start_gas`      | start position of its execution placement on the worker's gas clock      |
| `deferred_gas`   | the part of `sched_gas` the deterministic executors defer: it counts against the worker's gas limit without advancing its clock |

`block_height - arrival_height` is how many blocks a transaction was deferred
through the pending queue. Under the policies that emit a schedule, a
transaction takes `sched_gas - deferred_gas` on its worker's clock from
`start_gas`. Gas refunds are disabled on the C-chain since Apricot Phase 1,
so that is also what the executor's per-worker clock advances by when it runs
the transaction, less any unspent stipend headroom (see
`doc/deferred_sstore_worker_gas_design.md`). The single-lane policies
(`sequential_fill`, `very_bad`) emit no schedule and lay transactions out by
all of `sched_gas`. The file has one row per source transaction, so it is
opt-in.

## Emitted Tx Ordering

`PackedBlock.Txs` carries policy placement metadata (worker/start-gas/end-gas),
and emitted blocks are materialized in that policy order. The builder validates
both transaction count and emitted transaction order against the packed block
before returning an emitted block.
