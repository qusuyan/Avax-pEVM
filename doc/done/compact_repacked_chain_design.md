# Compact Repacked Chain Design

## Status

Implemented research harness. This document captures part 2 of the proposal: reading transactions from the current C-Chain and repacking them into a more compact chain with fewer blocks. This is intended as a simple way to test the effectiveness of the broader parallel execution approach.

This document is intentionally separate from the deterministic parallel EVM design. The two designs should remain independently understandable and evolvable.

The implemented slice lives under `tests/repack` and includes:

- a common candidate and speculative metadata model
- `sequential_fill` and a queue-based conflict-aware policy (since removed)
- bounded transaction-batch lookahead handling
- builder-owned pending replay and draining
- speculative execution against the evolving repacked-chain state
- concrete emitted-block reordering to match `PackedBlock.Txs`
- concrete repacked block materialization and optional height-keyed LevelDB output
- summary accounting, including queue padding as an accounting metric
- a reusable `TxnBatchBuilder` / `TxnBatchAssembler` split so non-block input streams, such as `microbench`, can use the same packing loop

Related work that remains outside this completed core design:

- on-chain filler transactions for materializing queue padding
- atomic transaction repacking, tracked in `doc/repack_atomic_todo.md`

## Goal

Take a stream of transactions from the current C-Chain and repack them into a new chain that:

- contains the same transaction workload
- uses fewer blocks
- exposes more parallelism across workers
- provides a practical testbed for evaluating throughput improvements

The design goal is not to perfectly solve optimal packing. Instead, it aims to provide a simple greedy algorithm that should produce a more compact chain and maximize transaction throughput in practice.

## High-Level Model

The proposer maintains:

- `n` transaction queues

where:

- `n` is the number of workers

The proposer also operates over bounded lookahead windows of input batches and carries deferred transactions across rounds.

Each queue corresponds to a worker lane. The proposer reads transactions in sequence, speculatively executes each transaction against the current state, and uses that speculative result to decide which queue should contain the transaction.

When all queues are full, the proposer emits a block from the queued transactions, advances the state, and starts building the next block.

## Input Window Model

The proposer reads transactions from bounded, disjoint input batches.

Let:

- `k` be the number of input batches examined in one round

The intent is that `k` is a tunable approximation of the set of transactions that were plausibly available to the proposer around the same time.

### Lookahead Guidance

The practical lower bound is:

- `k >= 2 * workers`

This lower bound is intended to ensure that the proposer sees enough input to keep the worker queues meaningfully occupied.

For repacking an existing chain, an input batch is normally one source block. In synthetic generators such as `microbench`, an input batch can be any deterministic transaction batch produced by the generator.

In practice, a larger `k` may be more appropriate because consecutive source blocks are often emitted close together in time, so the transactions in those blocks likely arrived around roughly the same period.

For experiments, `k` should be treated as a tunable parameter rather than a protocol constant.

## Inputs Per Transaction

For each observed transaction, the proposer speculatively executes it against the current state and derives:

- gas consumption
- read set
- write set

This speculative metadata is used only for placement and packing decisions.

## Queue Assignment Rules

### Rule 1: Conflicting Transactions Must Share a Queue

In the queue-based conflict-aware policy (since removed), a transaction conflicts with a queue if any of the following are true:

- the transaction's read set overlaps with the queue's aggregate write set
- the transaction's write set overlaps with the queue's aggregate read set
- the transaction's write set overlaps with the queue's aggregate write set

If it conflicts with exactly one queue, the new transaction is assigned to that queue.

This preserves a dependency order for transactions that are not safely parallelizable under the repacking model.

### Rule 2: Conflicts Across Multiple Queues

If the transaction conflicts with transactions spanning multiple queues, choose:

- the queue containing the last conflicting transaction in end-gas order

The purpose of this rule is to place the transaction after the latest relevant dependency in the current packed schedule.

More specifically:

- the start gas of a transaction should be greater than the end gas of every conflicting predecessor
- therefore, when there are conflicts across multiple queues, the transaction must be attached after the conflicting transaction with the highest end gas

This ensures that conflicting transactions remain ordered in a way that is compatible with the deterministic scheduler from part 1.

### Rule 3: No Conflicts

If the transaction does not conflict with any already-enqueued transaction, add it to:

- the queue with the lowest cumulative gas used

This is the greedy load-balancing rule. It aims to spread independent work across workers and keep the queues as balanced as possible.

## Queue Capacity Rule

Each queue is tracked against a per-worker gas capacity. Capacity checks use transaction gas limit for admission and speculative gas used for queue occupancy.

If a transaction must be assigned to a queue, but adding its gas limit would exceed the queue gas limit, then:

- mark that queue as full
- skip the transaction for now

This transaction is deferred until the next block-building round.

The same behavior applies whether the queue choice came from conflict placement or shortest-queue placement.

For oversized transactions, the current policy may raise the logical block gas limit so that a large transaction can fit in an empty queue. The builder may also raise the concrete in-progress block gas limit after a transaction is admitted. This is accepted as a research approximation.

## Block Emission Rule

If all queues are full, the proposer:

1. packs the currently queued transactions into a logical `PackedBlock`
2. orders the packed metadata by start gas consumption
3. emits the block
4. advances the state to the end of that emitted block
5. resets the queues
6. resumes packing deferred and subsequent transactions into the next block

This creates a greedy sequence of blocks, each of which attempts to fully utilize the parallel lanes before rolling over to the next block.

If the proposer has already consumed the full `k`-block input window for the current round, it may also emit the current block even if not all queues are full. This prevents the proposer from waiting indefinitely for a perfect fill once enough new input has already been observed.

The implemented policy object sorts its `PackedBlock` metadata by start gas before emission. The concrete block builder reorders the materialized transactions and receipts to match that policy order before finalizing the block. Receipt cumulative gas and transaction/log indices are rebuilt in emitted-block order.

## Executable Block Materialization

There is a gap between:

- the logical packed schedule computed by the repacker
- the actual transaction sequence that will be executed when these blocks are replayed

This gap matters most when one or more worker queues are underfilled. In that case, even a correctly ordered emitted block does not faithfully reflect the intended per-worker gas layout unless the empty intervals are materialized.

The current implementation materializes real transactions into concrete repacked blocks, writes them into the source chain view, accepts them locally, and can optionally write emitted blocks to a height-keyed LevelDB. It does not yet close underfilled queue gaps with on-chain filler transactions.

Padding is currently an accounting concept in summary output: `PackedBlock.QueueGasUsed` records per-worker queue usage, and summary generation can report padding relative to the queue gas target.

To close the replay-layout gap in a future iteration, the generated chain should include deterministic filler infrastructure. That design is now tracked separately in `doc/repack_filler_tx_design.md`.

## Intended Packing Strategy

The design uses a greedy policy:

- preserve dependency order by queue co-location
- spread independent transactions across queues
- keep adding work until every queue is full
- then emit the fullest block currently available

The intended effect is to maximize throughput by minimizing unnecessary serialization and reducing the number of emitted blocks.

## End-Gas Order

The design refers to choosing the queue containing the last conflicting transaction in end-gas order.

Conceptually:

- each queued transaction occupies a gas interval in its queue
- the interval ends at that transaction's end gas
- if a new transaction conflicts with multiple prior queued transactions across different queues, it should be attached to the queue whose conflicting predecessor finishes last in that gas order

This gives a deterministic rule for attaching a transaction to the latest dependency frontier among all conflicting queues.

The reason this matters is:

- a conflicting transaction must not begin before any conflicting predecessor has finished
- therefore the new transaction's start gas must be placed after the maximum end gas among its conflicting predecessors

## Start-Gas Order For Block Emission

When a logical `PackedBlock` is emitted, policy metadata is linearized by:

- start gas consumption

This gives a canonical metadata order for the block derived from the queue layout.

The concrete emitted block uses this order. The builder may execute and commit admitted transactions as they arrive, but before finalization it rewrites the emitted transaction and receipt order to match `PackedBlock.Txs`.

At a high level:

- queue placement defines the parallel structure
- start-gas order defines the intended final block serialization

## State Model

The proposer processes a transaction stream against a current state view.

Within a block-building round:

- speculative execution is used to derive gas, read set, and write set
- placement decisions are made relative to already-enqueued transactions
- included transactions are committed into the current in-progress repacked block state

After block emission:

- the proposer advances to the next state
- queue-local speculative metadata is cleared
- deferred transactions are reconsidered in the next round

## Deferred Transactions

A transaction can be skipped for now if its required queue is already full.

Deferred transactions are not dropped. They are carried into the next block-building round and reconsidered after the current block is emitted.

This allows the proposer to maintain the greedy packing policy without violating queue gas constraints.

### Deferred Transaction Priority

Deferred transactions are retried before subsequent normal processing after a block emission. Lookahead-boundary and finish drains also force-emits current work, then replay pending entries until replay stops making progress.

Conceptually, the candidate set after a block roll-over is:

1. deferred transactions from earlier rounds
2. transactions newly ingested from the next input batch window

Placement should attempt deferred transactions before newly ingested transactions after the current block rolls over.

This avoids starvation and ensures that input-batch windows only define how new input enters the system, not which transactions are most important to place next.

`Finish()` is best-effort: if entries are permanently not includable under the active policy constraints, they can remain pending.

## Correctness Intuition

This design relies on two ideas:

- read/write and write/write conflicts are serialized by placing them into the same queue
- independent transactions are distributed across queues to maximize parallel occupancy

By always attaching a conflicting transaction to the queue containing the latest conflicting predecessor, the proposer preserves dependency order while keeping the other queues as unconstrained as possible.

By always placing non-conflicting transactions into the lowest-gas queue, the proposer greedily balances work and increases the chance that all workers remain busy.

## Why This Is Useful

This repacking algorithm provides a simple and practical benchmark harness:

- it uses real transactions from the current C-Chain
- it transforms them into a chain that is intentionally more parallel-friendly
- it gives a direct way to measure how much throughput the new execution model can unlock

It is not necessary for this algorithm to be globally optimal. Its value comes from being:

- simple
- explainable
- deterministic once the placement rules are fixed
- effective enough to stress the parallel execution design

## Internal Data Tracked Per Queue

Each queue tracks:

- cumulative gas usage
- whether the queue is marked full
- aggregate read-set index for fast conflict checks
- aggregate write-set index for fast conflict checks

`PackedBlock.Txs` stores the ordered transaction metadata, including worker ID, start gas, and end gas for each placement.

## Resolved Questions

The current implementation resolves these earlier design questions:

- queue capacity is measured by gas, not transaction count
- queue capacity is a per-worker packing threshold
- deferred transactions are builder-owned pending entries and are retried in deterministic passes
- speculative execution uses the evolving repacked-chain state within the current round
- start gas is the selected queue's cumulative gas before placement
- end gas is start gas plus the transaction's effective gas
- shortest queue means lowest cumulative gas used, with worker ID as the tie-breaker
- emitted concrete block transactions and receipts are reordered to match policy `PackedBlock.Txs`
- write-write and write-after-read overlaps are treated as conflicts

## Related Follow-Up Work

- materialize queue padding with deterministic on-chain filler transactions
- optionally wire synthetic `microbench` transaction streams through `TxnBatchBuilder` with a microbench-specific assembler
- integrate atomic transaction handling; see `doc/repack_atomic_todo.md`

## Non-Goals

This document does not yet define:

- validator rules for accepting such a chain
- interaction with consensus or network-level proposer logic
- optimality guarantees for the greedy algorithm

## Summary

The proposer greedily builds blocks using `n` queues:

- read-after-write conflicts are forced into the same queue
- write-after-read and write-write conflicts are forced into the same queue
- multi-queue conflicts attach to the queue containing the last conflicting transaction in end-gas order
- non-conflicting transactions go to the lowest-gas queue
- full queues reject further assignments for the current round
- once all queues are full, the proposer emits a logical block in start-gas order and starts the next round

The intended outcome is a more compact chain with fewer blocks and higher effective transaction throughput.
