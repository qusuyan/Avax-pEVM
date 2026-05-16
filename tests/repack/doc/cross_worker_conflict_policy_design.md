# Cross-Worker Conflict Policy Design

## Status

Draft. This document specifies a new repacking policy that extends
`tests/repack/conflict_aware_policy.go` to place a conflicting transaction on a
*different* worker, gated by the conflicting predecessor's validation end gas,
rather than always appending to the conflicting queue.

## Goal

When a candidate transaction conflicts with one or more queues already placed
in the current block, the existing `ConflictAwarePolicy` has only one option:
append the candidate to the conflicting queue. If that queue is full it goes to
the pending queue and the block emits.

The new policy takes a different approach. For every candidate, it looks for
a worker on which the candidate's *execution* task can start at a gas value
strictly greater than the *validation* end gas of every conflicting
predecessor. If such a worker exists and the candidate's worst-case end gas
fits under the per-worker limit, the candidate is placed there. Otherwise it
defers to the pending queue. There is no same-queue conflict-append fallback:
either the candidate fits the cross-worker rule on some worker, or it waits.

This admits more transactions per block on conflict-light workloads at the
cost of producing a schedule with cross-worker dependencies, which the
deterministic executor must follow exactly. The policy therefore emits both
a packed block and a matching schedule.

The motivation is throughput: the conflict-aware baseline pays a serialization
cost whenever two transactions touch overlapping state, even when the
deterministic MVCC executor would happily run them on different workers as
long as the second one starts after the first one commits.

## Non-Goals

This design does not:

- change the candidate / read-set / write-set model in `tests/repack/model.go`
- change the offline `pack` driver in `tests/repack/pack/main.go`
- change consensus semantics, transaction encoding, or the on-chain ordering of
  receipts
- propose a new block layout or change how `LevelDBBlockWriter` serializes
  blocks (the schedule rides on the same database)
- specify the deterministic executor side; that is covered by
  `doc/prebuilt_schedule_deterministic_executor_design.md`. This policy is the
  *producer* whose output the prebuilt-schedule executor consumes.

## Background

`ConflictAwarePolicy` maintains one queue per worker. Each queue tracks the
union of the write sets of every transaction placed on it. When a new
candidate's read set overlaps any queue's write set, the candidate is
*appended* to that queue (sequential after every prior transaction in it).
This is correct because every prior transaction commits before the new one
starts on the same worker, but it imports a hard serialization cost even when
the conflicting prior writes were issued by a single transaction whose commit
boundary the deterministic executor can model precisely.

The deterministic executor (see
`doc/done/deterministic_parallel_evm_design.md`) already represents commit
boundaries with explicit `commitVersion = (gasAtCommit, txIndex)` values, and
the prebuilt-schedule extension lets a block builder dictate the exact
`(gas, workerID)` start position of every task. Together they make a
cross-worker placement safe whenever the new task's *execution start gas*
strictly exceeds the predecessor's *validation end gas* on its own worker.

## Policy Outline

The new policy reuses the per-worker queue model. Each queue tracks:

- the worker ID
- gas consumed so far on that worker (execution + validation, see below)
- the union of write sets placed on it
- the union of read sets placed on it (new, needed for the symmetric
  conflict check below)

In addition, the policy tracks per-transaction placement metadata for both the
execution task and the validation task. Validation placements are needed for
two reasons:

- the deterministic executor's prebuilt schedule expects one validation task
  per transaction, with its own `(Gas, WorkerID)` start position
- the cross-worker conflict gate reads the *validation end gas* of every
  predecessor

### Per-Validation Gas Accounting

Each validation task consumes 1 unit of scheduler gas on its worker, *under
two assumptions that the placement algorithm below upholds*:

1. **No re-execution.** The placement gate ensures every cross-worker
   conflicting predecessor has committed under its own `commitVersion`
   before the dependent candidate's execution starts, so the candidate's
   speculative reads resolve to the same predecessor versions that
   validation will later check against. Validation always succeeds on the
   first attempt.
2. **Deferred write-set commit gas is zero.** The deterministic executor's
   `runValidationTask` advances worker top-level gas by
   `EstimateCommitGas() + 1` during validation. Today
   `EstimateCommitGas()` is implemented as `0` (per
   `doc/done/write_deferred_root_worker_gas_accounting_design.md`,
   commit-side scheduler gas is intentionally out of scope for the first
   implementation), so the per-tx validation cost reduces to the constant
   `+1` boundary bump after `commitTx`. If `EstimateCommitGas()` ever
   becomes non-zero, this policy will under-budget by exactly that amount
   per tx and Rule 1 of the prebuilt-schedule executor will reject the
   resulting schedule. That is a real revisit, not just a polish item.

Together, the two assumptions make the *runtime* validation cost on any
worker exactly 1 gas per validation, and the policy's accounting matches
the executor's runtime accounting:

```text
queueGasUsed[w] += tx.GasUsed   // execution: all consensus gas (write-deferred
                                // commit gas is zero under assumption 2, so
                                // tx.GasUsed is the full execution-phase cost)
queueGasUsed[w] += 1            // validation: commitTx's +1 boundary bump
```

### No Re-Execution Is A Hard Contract

The deterministic executor permits validation to fail and re-execute. This
policy *forbids* that outcome: if any tx's validation actually re-executes
at runtime, the worker's top-level gas advances past the schedule's
reservation for that tx (re-execution costs another `tx.GasUsed`), and
Rule 1 of the prebuilt-schedule executor returns `ScheduleInvalidError`
on the worker's next pop. The policy's correctness therefore depends on
both the broader conflict gate (next section) and the executor's
deterministic MVCC visibility — a non-deterministic executor or a partial
conflict gate would invalidate every schedule this policy emits.

### Conflict Definition

For a new candidate with read set `R` and write set `W`, a queue `q` is
conflicting iff:

```text
Overlaps(R, q.writeSet)  ||
Overlaps(W, q.writeSet)  ||
Overlaps(W, q.readSet)
```

All three cases must be gated, not just the first. The reasoning:

- **Read-vs-write** (`Overlaps(R, q.writeSet)`): the candidate reads a key
  some queue's transaction wrote. Without gating, the candidate would see
  a stale predecessor under MVCC visibility.
- **Write-vs-write** (`Overlaps(W, q.writeSet)`): the candidate and a
  queued transaction both write the same key. Under MVCC the *later*
  writer must produce the larger `commitVersion`. The prebuilt-schedule
  executor's validation chain (V(i) waits for V(i-1)) makes commit
  versions monotone in `txIndex` order, but only if the policy actually
  treats this pair as ordered — i.e., places the candidate after the
  queued writer. Without gating, the two writes could land at gases that
  invert their tx-order intent, and a later reader would see the wrong
  one as the "newest predecessor".
- **Write-vs-read** (`Overlaps(W, q.readSet)`): the candidate writes a
  key some queued transaction reads. The queued transaction's validation
  re-resolves its read set against its tagged snapshot; if the candidate
  commits at a version less than that snapshot (i.e., the candidate
  squeezes in below the queued tx in version space), the queued tx's
  validation fails and re-executes. That violates the no-re-execution
  contract above.

Because the third case requires reading from queues' read sets, queues
now track an accumulated `readSet` in addition to the existing
`writeSet`. `queueState` widens by one field; every placement merges the
candidate's `R` into the chosen queue's `readSet` along with the
existing `writeSet ∪= W`.

### Placement Decision For A New Candidate

For a new candidate with read set `R` and write set `W`:

1. Compute the set of conflicting queues using the three-way definition
   above.

2. Compute the minimum execution start gas:

   ```text
   minStartGas = max over conflicting predecessors of (predecessor.V.endGas) + 1
   ```

   The `+1` is intentionally conservative. The executor's total order is
   lexicographic on the packed `(gas, workerID)` position, so a candidate
   placed on a worker with a higher worker ID could in principle start at
   exactly the predecessor's V.endGas. Adding `+1` is independent of
   worker IDs and always strictly clears the predecessor's commit version
   regardless of where the candidate lands.

   When there are no conflicting predecessors, `minStartGas = 0`.

3. Try every worker, in some deterministic order (e.g. smallest current
   `queueGasUsed`, ties by worker ID). For each candidate worker `w`:

   - Compute the proposed start gas on `w`:

     ```text
     startGas = max(minStartGas, queueGasUsed[w])
     ```

     `queueGasUsed[w]` is the gas at which the next task on `w` can begin;
     `minStartGas` is the conflict floor. The execution task starts at
     whichever is larger.

   - Compute the actual and worst-case end gases:

     ```text
     execEndGas    = startGas + tx.GasUsed          // actual progression
     valEndGas     = execEndGas + 1                 // actual progression
     worstExecEnd  = startGas + tx.Gas()            // worst-case for parser
     worstValEnd   = worstExecEnd + 1               // worst-case for parser
     ```

     `tx.GasUsed` is the speculative consensus gas, used for tight
     scheduling. `tx.Gas()` is the consensus gas limit, used for the
     per-worker block-gas-limit reservation that matches the
     prebuilt-schedule executor's parse-time check (see
     `doc/prebuilt_schedule_deterministic_executor_design.md`, *Schedule
     Well-Formedness*).

   - Reject `w` if `worstValEnd > constraints.GasLimit`.

   The first acceptable worker wins.

4. If a worker was found, record:

   - `E.placement = (worker: w, startGas, endGas: execEndGas)`
   - `V.placement = (worker: w, startGas: execEndGas, endGas: valEndGas)`
   - `queueGasUsed[w] = valEndGas`
   - `queues[w].writeSet ∪= W`
   - `queues[w].readSet ∪= R`

5. Append the packed transaction to `current.Txs` and update
   `current.QueueGasUsed[w]` to match `queueGasUsed[w]`.

6. **If no worker was acceptable in step 3**, mark every queue whose
   remaining gas room (`constraints.GasLimit - queueGasUsed[w]`) is too
   small for this candidate (`worstValEnd > constraints.GasLimit`) as
   full. Then:

   - If every queue is now full and `len(current.Txs) > 0`, emit the
     current block: sort by V.startGas (under the packed
     `(gas, workerID)` total order), build the matching `Schedule`,
     reset state, and return `PushResult{EmittedBlock, EmittedSchedule,
     CandidateIncluded: false}`.
   - Otherwise just return `PushResult{CandidateIncluded: false}`; the
     builder routes the candidate to the pending queue.

   This emission step is the only thing that flushes the policy's
   current block from inside `PushCandidate` — there is no
   conflict-append fallback. The builder also force-emits at lookahead
   boundaries and at `Finish`, same as today.

### Block Tx List Order: Commit Order

The block's transaction list is sorted at emit time by *V.startGas under
the packed `(gas, workerID)` total order* — the same total order the
deterministic executor uses for its commit version comparisons. Two
validation tasks scheduled at the same raw gas on different workers are
broken by worker ID; this matters because the underlying sort key is
lexicographic, not numeric on gas alone.

Equivalently, the sort is by V.endGas (also under the packed order),
since every validation task costs the same 1 gas under the no-re-execution
and zero-commit-gas assumptions above. The deterministic executor commits
transactions in `commitVersion = (gasAtCommit, txIndex)` lexicographic
order, so anchoring `txIndex` to V order makes commit order and
`cumulativeGasUsed` order agree by construction:

> Final block tx list order == ascending packed `(V.startGas, workerID)` order
> (equivalently, ascending packed `(V.endGas, workerID)` / commit order).

The placement rules above already keep V positions unique within a block:
every new validation task is placed at `V.startGas = E.endGas` on some
worker, and `queueGasUsed[w]` is strictly increased by `tx.GasUsed + 1` each
time `w` accepts a task, so no two tasks on the same worker share a V
position. Cross-worker collisions at the same raw gas are broken by
worker ID under the packed total order.

Because the block tx list is sorted by V.startGas, the prebuilt-schedule
executor's `startGasOf(V(i)) > startGasOf(V(i-1))` requirement is
automatically satisfied — `i` and `i-1` are defined as the immediately
adjacent positions in V.startGas order, so the inequality is just "the
list is sorted". No separate validation-chain check at placement time is
needed.

The other prebuilt-schedule requirement, `startGasOf(V(i)) > startGasOf(E(i))`,
is satisfied per-tx by placing `V(i)` strictly after `E(i)` on the same
worker (V.startGas = E.endGas, with E.endGas > E.startGas because
`tx.GasUsed > 0`).

Execution start gases are not constrained to be monotone in block tx order:
two transactions can have `E(j).startGas > E(k).startGas` while
`V(j).startGas < V(k).startGas`, because `tx_j` may take much less
execution gas than `tx_k`. That is fine — only V order needs to match
block tx order.

## Schedule Emission

The policy's output is no longer just a `PackedBlock`. It is a pair
`(PackedBlock, Schedule)`, where:

```text
Schedule {
    BlockHeight uint64
    Tasks       []TaskPlacement
}

TaskPlacement {
    Kind     Kind   // Execute or Validate
    TxIndex  int    // index within PackedBlock.Txs (V.startGas / commit order)
    Gas      uint64
    WorkerID int
}
```

For every transaction the policy emits two `TaskPlacement` entries: one
`Execute` and one `Validate`. `TxIndex` is assigned at emit time, after
the block's tx list is sorted by V position under the packed
`(gas, workerID)` order, so that the schedule's `txIndex`es match the
order the receipts and `cumulativeGasUsed` are built in.

The schedule satisfies, by construction, every well-formedness condition that
`doc/prebuilt_schedule_deterministic_executor_design.md` requires:

- one `Execute` and one `Validate` placement per tx
- every placement's start gas is `< constraints.GasLimit` (per-worker limit)
- worst-case end gas (`startGas + tx.Gas() + 1`) is `< constraints.GasLimit`
- `startGasOf(V(i)) > startGasOf(E(i))` (V placed at E.endGas, with non-zero
  exec gas)
- `startGasOf(V(i)) > startGasOf(V(i-1))` (auto-satisfied: txs are sorted
  by V.startGas, so adjacent positions are strictly ordered)
- no same-(gas, workerID) collisions on a single worker

The policy is in fact the canonical source of well-formed schedules — every
schedule it emits should pass the prebuilt-schedule executor's parser without
modification.

## Storage

Emitted blocks already flow through `LevelDBBlockWriter` (see
`tests/repack/blockdb.go`), keyed by `reexecute.BlockKey(blockNumber)`.
Schedules are written into the same LevelDB instance under a separate key
prefix, e.g.:

```text
scheduleKey(blockNumber) = append([]byte("sch/"), uint64LE(blockNumber)...)
```

The exact prefix is an implementation detail; the only requirements are:

- the key space does not collide with `reexecute.BlockKey`
- block and schedule for the same height are not split across LevelDB
  batches. The current `LevelDBBlockWriter` (`tests/repack/blockdb.go`)
  flushes its batch whenever `batch.Size() > 10 MiB`. If the schedule
  arrives on a separate `WriteSchedule` call between two `WriteBlock`
  calls, the size-driven flush in between can persist a block without
  its schedule (or a schedule without its block) on a crash. Either
  pack the block and the schedule into a single combined `Put` keyed
  by height, or extend the writer to enforce "size check happens only
  on block/schedule pair boundaries". The first implementation should
  use the combined-Put form to keep the atomicity contract simple.

A `LevelDBScheduleWriter` (mirroring `LevelDBBlockWriter`) exposes the
encoding and batching logic when the combined-Put form is not used; a
corresponding reader in `block_reader.go` returns the schedule alongside
the block.

The schedule encoding is RLP, mirroring `LevelDBBlockWriter.WriteBlock`.
Versioning is provided by a leading byte (e.g. `0x01` for the initial
format) so that future schedule extensions (re-execution hints, custom
boundary bumps) can be added without a database migration.

## Correctness Argument

The new policy preserves the existing repack correctness contract:

- **Same final state as sequential execution.** Cross-worker placement uses
  start gas `>` predecessor commit gas, so the dependent transaction's
  MVCC start version `(execStartGas, 0)` falls strictly above the
  predecessor's commit version `(predValEndGas, predTxIndex)`. The
  predecessor's writes are therefore visible to the dependent transaction's
  speculative reads. Validation re-checks the read set under the dependent
  transaction's own tagged snapshot, so a racy commit from any unrelated
  worker is still caught — but because the policy already gates every
  cross-worker placement above the union of conflicting validation end
  gases, no validation will actually need to fail and re-execute.
- **Block tx list order matches commit order.** The block is sorted by
  V position under the packed `(gas, workerID)` order at emit time, and
  placement guarantees unique V positions, so `txIndex` agrees with the
  order `cumulativeGasUsed` and receipts are built in at runtime. The
  argument is short:
  - The prebuilt-schedule executor's Rule 3 runtime check makes
    `V(i)` wait until `V(i-1).commitCompletionPos` is strictly less
    than `V(i)`'s packed position. So `V(i-1).actualCommitPos <
    V(i).scheduledPos`.
  - After Rule 1 padding, `V(i)`'s actual gas at validation start is
    `V(i).scheduledStartGas`. Under the zero-commit-gas assumption the
    only thing the validation work adds is the `+1` boundary bump, so
    `V(i).actualCommitPos = (V(i).scheduledStartGas + 1, V(i).workerID)`,
    which is strictly greater than `V(i).scheduledPos`.
  - Chaining: `V(i-1).actualCommitPos < V(i).scheduledPos < V(i).actualCommitPos`.
    By induction over `i`, actual commit positions are strictly monotone
    in txIndex order, which is exactly what the executor's
    `commitVersion = (gasAtCommit, txIndex)` lexicographic compare
    needs to keep MVCC visibility consistent with tx order.
- **Validation chain.** Auto-satisfied by the V.startGas sort: adjacent
  positions in block tx order are strictly increasing in V.startGas, so
  `startGasOf(V(i)) > startGasOf(V(i-1))` is just "the list is sorted".
- **Validation cost is uniform.** Because every cross-worker placement is
  gated above the relevant predecessors' commit gas, no validation needs
  to re-execute, and every validation task contributes exactly 1 unit of
  worker gas. Worker gas accounting in the policy therefore matches the
  runtime executor's behavior to the gas.
- **Per-worker gas limit.** Each placement checks `valEndGas <=
  constraints.GasLimit` before accepting; the same-block-limit guarantee in
  the prebuilt-schedule design then makes the runtime executor's parser
  accept the resulting schedule.
- **Pending replay.** Candidates rejected by the new policy go through the
  existing pending queue and replay mechanism unchanged.

## Relationship To `ConflictAwarePolicy`

The new policy is not a strict extension of `ConflictAwarePolicy`. The two
policies make different trade-offs on conflicting candidates:

- `ConflictAwarePolicy` always finds a home for a conflicting candidate
  by appending it to a conflicting queue (or, if every queue is full,
  emits the block and lets the candidate seed the next one). The price
  is forced same-worker serialization.
- The new policy may decline to place a conflicting candidate at all if
  no worker has room for it at the gated start gas, and defers it to
  the pending queue. The pending queue is processed by the existing
  builder loop (`TxnBatchBuilder`) and the candidate gets another shot
  on the next block.

Workloads with no conflicts (or where the cross-worker gate fits trivially
within the per-worker gas limit) will see the new policy admit at least as
many transactions per block as `ConflictAwarePolicy`. Workloads dominated
by tight gas budgets and large conflicts may see the new policy defer
candidates that `ConflictAwarePolicy` would have squeezed into a
conflicting queue. Both policies remain available; the offline `pack`
driver chooses between them by name.

## Implementation Sketch

A new file `tests/repack/cross_worker_conflict_policy.go` adds:

- `type CrossWorkerConflictPolicy struct` holding the per-queue state
  (now including `readSet` for the symmetric conflict check), the per-txn
  placements (execution and validation), and the constraints
- `NewCrossWorkerConflictPolicy(constraints Constraints) (*CrossWorkerConflictPolicy, error)`
- `PushCandidate` implementing the placement algorithm above (no
  same-queue fallback: a candidate that does not fit on any worker is
  either reported as `CandidateIncluded: false` for pending replay, or
  triggers a block emission when every queue is full)
- `ForceEmitCurrent` returning the current `(PackedBlock, Schedule)` pair,
  with the block sorted by V position under the packed `(gas, workerID)`
  order
- `Name() string` returning `"cross_worker_conflict"`

The existing `PackedTx` (`tests/repack/model.go`) carries a single
`Placement`. This policy needs both an execution and a validation
placement per tx. `PackedTx` widens accordingly:

```go
type PackedTx struct {
    Candidate Candidate
    Execute   Placement
    Validate  Placement
}
```

`SequentialFillPolicy` and `ConflictAwarePolicy` continue to set
`Validate` to a zero-value (or to a one-off "no schedule emitted" sentinel);
downstream consumers that don't read `Validate` are unaffected. The
existing `Placement` field is renamed to `Execute` for clarity, with
backwards-compatible accessor methods if any external caller depends on
it.

`PackedBlock.SortByStartGas` is supplemented (not replaced) with
`SortByValidatePosition` that sorts by `(Validate.StartGas,
Validate.WorkerID)`. The new policy calls the new sort; existing policies
continue to call the old one.

The existing `PushResult` (`tests/repack/policy.go`) gains
`EmittedSchedule *Schedule`. Go zero-values pointer fields, so neither
`SequentialFillPolicy` nor `ConflictAwarePolicy` requires source edits;
downstream consumers treat a nil schedule as "use the executor's
algorithmic scheduling".

The `TxnBatchAssembler.EmitCurrent` method (`tests/repack/builder.go`)
currently returns only `*types.Block`. To carry the schedule through
to the writer, it widens to return `(*types.Block, *Schedule, error)`,
or grows a sibling `EmitCurrentWithSchedule` method. The offline
`pack/main.go` driver, which today constructs the `BlockWriter` and
threads it through `BuildOptions`, similarly grows a `ScheduleWriter`
plumbing point (or, under the combined-Put storage form, threads only
the existing `BlockWriter` with an updated payload encoding).

The pseudocode in *Placement Decision For A New Candidate* uses
`tx.GasUsed` and `tx.Gas()` directly for brevity. The implementation
should mirror the existing two policies and use
`cand.Metadata.EffectiveGas(cand.Tx.Gas())` so that a missing
speculative gas-used falls back to the consensus gas limit.

## Testing

The first implementation adds:

- `tests/repack/cross_worker_conflict_policy_test.go` exercising:
  - no-conflict cases: candidate placed on least-loaded worker, V follows E
    on the same worker, block tx list sorted by V position
  - single-conflict cases where the candidate fits on a non-conflicting
    worker at `predValEndGas + 1`
  - multi-conflict cases where `minStartGas` is the maximum across several
    predecessors
  - all three conflict directions are gated: read-vs-write, write-vs-write,
    and write-vs-read. Tests for each include a scenario where the
    candidate would be admitted under a narrower R-vs-WS check but is
    correctly deferred or re-positioned under the three-way check.
  - block tx list order: an execution placement with low `startGas` but
    long `gasUsed` appears *later* in the block tx list than a parallel
    placement with higher `startGas` but tiny `gasUsed`, because V order
    inverts E order in that scenario
  - per-worker gas-limit exhaustion uses `tx.Gas()` (not `tx.GasUsed`):
    a candidate whose `worstValEnd = startGas + tx.Gas() + 1` exceeds the
    per-worker limit is deferred even if its speculative `GasUsed` would
    have fit
  - emission trigger: a sequence of candidates that fills every queue's
    worst-case room produces an `EmittedBlock` and `EmittedSchedule` on
    the next push, with the rejecting candidate going to pending
  - no same-queue fallback: a candidate that conflicts with every worker's
    write set and cannot fit on any non-conflicting worker is deferred,
    not appended to a conflicting queue
- end-to-end test: feed an emitted `(PackedBlock, Schedule)` into the
  prebuilt-schedule deterministic executor (once that lands) and assert
  identical receipts to a sequential execution of the same block, with
  zero re-executions reported by the executor

## Open Questions

- **Commit-side scheduler gas.** This design assumes
  `EstimateCommitGas()` is `0`, matching the current state of
  `doc/done/write_deferred_root_worker_gas_accounting_design.md`. When
  the deferred-root follow-up gives commit work non-zero scheduler gas,
  the policy will need a per-tx commit-gas estimate (added to
  `TxMetadata`) and updated per-worker accounting:
  `queueGasUsed[w] += tx.GasUsed + commitGas + 1` per placement, with
  matching changes to the worst-case end-gas reservation. Until that
  lands, the policy and the executor agree on a 1-gas validation cost.
- **Validation placement.** This design places `V(i)` immediately after
  `E(i)` on the same worker. With block tx order anchored to V position,
  the chain invariant comes free, so the simpler alternative (a dedicated
  validation worker) is no longer needed for correctness. It may still
  be worth revisiting if a future workload shows validation contending
  with execution on the same worker.
- **Schedule format versioning.** The single-byte version prefix is enough
  for additive changes. If the on-wire shape ever needs to break backwards
  compatibility, a separate key namespace (e.g. `sch2/`) is preferable to
  in-place migration.
- **Pending-queue interaction.** When a candidate is deferred to pending and
  replayed later, the policy's `queueGasUsed` and the set of placed
  predecessors will have moved on. The replayed candidate must recompute
  `minStartGas` against the *current* set of conflicting predecessors,
  which the existing pending replay loop in `TxnBatchBuilder` already
  supports. A targeted test should confirm that a deferred candidate
  doesn't get stuck on a stale `minStartGas` value cached at first push.
