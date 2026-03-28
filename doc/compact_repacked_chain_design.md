# Compact Repacked Chain Design

## Status

Draft. This document captures part 2 of the proposal: reading transactions from the current C-Chain and repacking them into a more compact chain with fewer blocks. This is intended as a simple way to test the effectiveness of the broader parallel execution approach.

This document is intentionally separate from the deterministic parallel EVM design. The two designs should remain independently understandable and evolvable.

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

The proposer also operates over bounded lookahead windows of input blocks and carries deferred transactions across rounds.

Each queue corresponds to a worker lane. The proposer reads transactions in sequence, speculatively executes each transaction against the current state, and uses that speculative result to decide which queue should contain the transaction.

When all queues are full, the proposer emits a block from the queued transactions, advances the state, and starts building the next block.

## Input Window Model

The proposer reads transactions from bounded, disjoint windows of input blocks.

Let:

- `k` be the number of input blocks examined in one round

The intent is that `k` is a tunable approximation of the set of transactions that were plausibly available to the proposer around the same time.

### Lookahead Guidance

The practical lower bound is:

- `k >= 2 * workers`

This lower bound is intended to ensure that the proposer sees enough input to keep the worker queues meaningfully occupied.

In practice, a larger `k` may be more appropriate because consecutive blocks are often emitted close together in time, so the transactions in those blocks likely arrived around roughly the same period.

For experiments, `k` should be treated as a tunable parameter rather than a protocol constant.

## Inputs Per Transaction

For each observed transaction, the proposer speculatively executes it against the current state and derives:

- gas consumption
- read set
- write set

This speculative metadata is used only for placement and packing decisions.

## Queue Assignment Rules

### Rule 1: Conflicting Transactions Must Share a Queue

If a transaction's read set overlaps with the write set of a transaction already placed in a queue, then the new transaction must be added to that same queue.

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

- the shortest queue

This is the greedy load-balancing rule. It aims to spread independent work across workers and keep the queues as balanced as possible.

## Queue Capacity Rule

Each queue is tracked against a gas capacity limit.

If a transaction must be assigned to a queue, but adding it would make that queue exceed the gas limit, then:

- mark that queue as full
- skip the transaction for now

This transaction is deferred until the next block-building round.

The same behavior applies whether the queue choice came from conflict placement or shortest-queue placement.

## Block Emission Rule

If all queues are full, the proposer:

1. packs the currently queued transactions into a block
2. orders the block by start gas consumption
3. emits the block
4. advances the state to the end of that emitted block
5. resets the queues
6. resumes packing deferred and subsequent transactions into the next block

This creates a greedy sequence of blocks, each of which attempts to fully utilize the parallel lanes before rolling over to the next block.

If the proposer has already consumed the full `k`-block input window for the current round, it may also emit the current block even if not all queues are full. This prevents the proposer from waiting indefinitely for a perfect fill once enough new input has already been observed.

## Executable Block Materialization

There is a gap between:

- the logical packed schedule computed by the repacker
- the actual transaction sequence that will be executed when these blocks are replayed

This gap matters most when one or more worker queues are underfilled. In that case, the emitted block no longer faithfully reflects the intended per-worker gas layout.

To close that gap, the generated chain should include deterministic filler infrastructure.

### Bootstrap Block

The first generated block should include:

- a dedicated sender account for each worker queue
- a dedicated filler contract for each worker queue

The bootstrap block funds each worker-local sender and deploys one worker-local filler contract from that sender.

### Filler Contract Semantics

Each filler contract should be extremely simple and deterministic. The intended implementation is a contract whose runtime immediately traps so that a call to it consumes the full gas limit provided to the transaction.

This gives a direct way to materialize a planned queue-gas gap as an actual executed transaction.

### Padding Rule

For each subsequent emitted block:

- if a worker queue is underfilled relative to the per-queue gas target
- emit one or more filler calls from that worker's dedicated sender to that worker's dedicated filler contract
- assign the filler call gas limit to match the remaining queue gas gap

The purpose is not to add meaningful computation. The purpose is to preserve the planned per-worker gas intervals so that the executed block more closely matches the logical packed schedule.

### Worker Isolation

Filler transactions should be worker-local:

- one dedicated sender per worker
- one dedicated filler contract per worker

This ensures that filler calls do not create cross-worker conflicts and do not interfere with the placement of real transactions.

### Priority Rule

Filler transactions are strictly lower priority than real transactions.

They should only be introduced after the repacker has already decided that:

- no more real transactions can be placed into that queue for the current emitted block, or
- the current input window has been exhausted and the block must be emitted anyway

### Small Residual Gaps

In practice, very small residual gaps may remain if the remaining gap is smaller than the minimum gas required for a valid filler call.

That is acceptable. The goal is to preserve the queue shape as closely as possible, not to require mathematically perfect filling in every case.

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

When a block is emitted, transactions are linearized by:

- start gas consumption

This gives a canonical transaction order for the block derived from the queue layout.

This start-gas order is also the actual transaction order that the deterministic parallel EVM from part 1 will use for scheduling.

At a high level:

- queue placement defines the parallel structure
- start-gas order defines the final block serialization

## State Model

The proposer processes a transaction stream against a current state view.

Within a block-building round:

- speculative execution is used to derive gas, read set, and write set
- placement decisions are made relative to already-enqueued transactions

After block emission:

- the proposer advances to the next state
- queue-local speculative metadata is cleared
- deferred transactions are reconsidered in the next round

## Deferred Transactions

A transaction can be skipped for now if its required queue is already full.

Deferred transactions are not dropped. They are carried into the next block-building round and reconsidered after the current block is emitted.

This allows the proposer to maintain the greedy packing policy without violating queue gas constraints.

### Deferred Transaction Priority

Deferred transactions should be prioritized over newly ingested transactions in the next round.

Conceptually, the candidate set for a new round is:

1. deferred transactions from earlier rounds
2. transactions newly ingested from the next disjoint `k`-block input window

Placement should always attempt deferred transactions first.

This avoids starvation and ensures that disjoint windows only define how new input enters the system, not which transactions are most important to place next.

## Correctness Intuition

This design relies on two ideas:

- conflicting transactions are serialized by placing them into the same queue
- independent transactions are distributed across queues to maximize parallel occupancy

By always attaching a conflicting transaction to the queue containing the latest conflicting predecessor, the proposer preserves dependency order while keeping the other queues as unconstrained as possible.

By always placing non-conflicting transactions into the shortest queue, the proposer greedily balances work and increases the chance that all workers remain busy.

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

## Suggested Internal Data Tracked Per Queue

For design purposes, each queue likely needs to track:

- ordered list of enqueued transactions
- cumulative gas usage
- whether the queue is marked full
- aggregate write-set index for fast conflict checks
- start-gas and end-gas positions for queued transactions

This is not yet a commitment to a specific implementation, but these are the main pieces the algorithm appears to require.

## Open Questions

The following details should be refined later:

- exact meaning of "queue already has more txns than the gas limit"
  - likely this should be interpreted as queue gas usage exceeding its gas budget, not transaction count
- whether queue capacity is a hard per-worker gas limit or a heuristic packing threshold
- how deferred transactions are stored and re-tried
- whether conflict detection should consider only read-write overlap or also write-write overlap
- whether speculative execution for placement should use the original chain state or the evolving packed-chain state within the current round
- exact definition of start gas and end gas in the repacked schedule
- whether shortest queue is measured by gas, by transaction count, or by end-gas position

## Non-Goals

This document does not yet define:

- the exact wire format or persistence of the repacked chain
- validator rules for accepting such a chain
- interaction with consensus or network-level proposer logic
- optimality guarantees for the greedy algorithm

## Summary

The proposer greedily builds blocks using `n` queues:

- conflicting transactions are forced into the same queue
- multi-queue conflicts attach to the queue containing the last conflicting transaction in end-gas order
- non-conflicting transactions go to the shortest queue
- full queues reject further assignments for the current round
- once all queues are full, the proposer emits a block in start-gas order and starts the next round

The intended outcome is a more compact chain with fewer blocks and higher effective transaction throughput.
