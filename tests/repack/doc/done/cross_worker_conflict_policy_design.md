# Cross-Worker Conflict Policy Design

## Status

Implemented. This document specifies the repacking policy in
`tests/repack/cross_worker_conflict_policy.go`, which places a candidate's
execution and validation tasks **independently** on (possibly different)
workers gated by conflict-aware gas floors. It emits a `PackedBlock` together
with a `*blockexecutor.Schedule` that is directly consumable by the
prebuilt-schedule deterministic executor
(`doc/done/prebuilt_schedule_deterministic_executor_design.md`).

## Goal

When a candidate transaction conflicts with one or more transactions already
placed in the current block, the existing `ConflictAwarePolicy` has only one
option: append the candidate to the conflicting queue. If that queue is full
the block emits.

The new policy takes a different approach. For every candidate, it computes
two floors against the per-transaction record of previously placed
transactions:

- `execFloor` gates the candidate's *execution* start gas, enforcing strict
  MVCC visibility for read-vs-write conflicts.
- `validateFloor` gates the candidate's *validation* start gas, enforcing the
  validation chain's packed ordering for write-vs-write and write-vs-read
  conflicts.

E and V are then scheduled independently on whichever workers minimize the
idle gas wasted, with V allowed to land on a different worker than E. The
executor's Rule 1 (forward-only worker gas advance) handles any idle gap
between E.endGas and V.startGas as a silent fast-forward.

There is no same-queue conflict-append fallback: a candidate that does not fit
anywhere is deferred to the pending queue.

The motivation is throughput: the conflict-aware baseline pays a hard
serialization cost whenever two transactions touch overlapping state, even
when the deterministic MVCC executor would happily run them on different
workers as long as the second one starts after the first one commits.

## Non-Goals

- change the candidate / read-set / write-set model in `tests/repack/model.go`
  beyond renaming `PackedTx.Placement` to `Execute` and adding `Validate`
- change consensus semantics, transaction encoding, or the on-chain ordering
  of receipts
- specify the deterministic executor side; that is covered by
  `doc/done/prebuilt_schedule_deterministic_executor_design.md`. This policy
  is the *producer* whose output the prebuilt-schedule executor consumes.

## Per-Validation Gas Accounting

Each validation task consumes exactly `validationGasPerTx = 1` of scheduler
gas on its worker, under two assumptions that the placement algorithm below
upholds:

1. **No re-execution.** The placement gates ensure every cross-worker
   conflicting predecessor has committed under its own `commitVersion`
   before the dependent candidate's execution starts, so the candidate's
   speculative reads resolve to the same predecessor versions that
   validation will later check against. Validation always succeeds on the
   first attempt.
2. **Deferred write-set commit gas is zero.** The deterministic executor's
   `runValidationTask` advances worker top-level gas by
   `EstimateCommitGas() + 1` during validation. `EstimateCommitGas()` is
   `0` today (per `doc/done/write_deferred_root_worker_gas_accounting_design.md`),
   so the per-tx validation cost reduces to the constant `+1` boundary
   bump after `commitTx`. If `EstimateCommitGas()` ever becomes non-zero,
   this policy will under-budget by exactly that amount per tx and Rule 1
   of the prebuilt-schedule executor will reject the resulting schedule.
   That is a real revisit, not a polish item — see *Open Questions*.

## Data Model

```go
type CrossWorkerConflictPolicy struct {
    constraints Constraints
    current     PackedBlock  // .Txs kept sorted ascending by Validate.StartGas
    queues      []crossQueueState
}

type crossQueueState struct {
    workerID int
    gasUsed  uint64  // next available scheduled gas on this worker
    isFull   bool    // exhausted under the per-worker gas limit
}
```

`current.Txs` carries the per-transaction records that drive both the
conflict floor computation and the Rule 3 collision resolver — the read/write
sets and validation placement of each previously placed tx live in
`Candidate.Metadata.ReadSet`/`WriteSet` and `Validate.StartGas`/`WorkerID`.
The slice is kept sorted by `Validate.StartGas` via `sort.Search`-based
insertion in `insertPacked` so that `resolveValCollisions` can binary-search
to the relevant neighborhood.

## Conflict Floors

For a new candidate with read set `R` and write set `W`, the policy walks
every previously placed tx `p` and accumulates:

- `execFloor`: for any `p` with `Overlaps(R, p.WriteSet)` (R-vs-W),
  `execFloor = max(execFloor, p.V.startGas + 2)`. The `+2` produces
  `p.V.endGas + 1` under 1-gas validation: strictly greater than
  `p.V.endGas` in the gas field, which clears the predecessor's commit
  version `(V.endGas, txIndex+1)` regardless of which workers are involved.
  See `statedb_mvcc_block_state.go`'s strict `newestBefore` and
  `commitVersionForWorkerGas`'s `txIndex+1` low bits.

- `validateFloor`: for any `p` with `Overlaps(W, p.WriteSet)` (W-vs-W) or
  `Overlaps(W, p.ReadSet)` (W-vs-R), `validateFloor = max(validateFloor,
   p.V.startGas + 2)`. Same +2 lift, applied to the V placement instead of
  the E placement. Conceptually: the candidate's V must come strictly after
  the predecessor's V in the packed total order.

After the E worker is chosen, `validateFloor` is widened to include
`eEnd + 1` if not already higher:

```text
validateFloor = max(validateFloor, eEnd + 1)
```

This single fold covers two distinct requirements:

- Same-worker V: `V.startGas >= eEnd + 1` leaves a one-gas idle gap that
  the executor's Rule 1 advance silently consumes.
- Cross-worker V: `V.startGas > eEnd` in the gas field, so `V.Pos`
  strictly clears `E.execCompletionPos` under packed `(gas, workerID)`
  order regardless of worker-ID assignment.

### Why the `+2` on the V floor (rather than `+1`)

A naive `+1` lift (`validateFloor = p.V.startGas + 1 = p.V.endGas`) is
sufficient to make `V(i).Pos > p.V.Pos` under packed order, but it is NOT
sufficient for the executor's *Rule 3 runtime check*:

```text
V(i-1).commitCompletionPos <= V(i).scheduledPos    // packed (gas, workerID)
```

where `V(i-1).commitCompletionPos = ((V(i-1).startGas + 1) << shift |
V(i-1).workerID)`. With `V(i).startGas == V(i-1).startGas + 1` and
`V(i-1).workerID > V(i).workerID`, the predecessor's commit at `+1` lands
above the candidate's scheduled position — Rule 3 fails at runtime even
though the parse-time check passes. The `+2` lift ensures the candidate's V
clears the predecessor's commit position regardless of worker assignment.

## Placement Algorithm

Per `PushCandidate(candidate)`:

```text
1. txGasLimit = candidate.Tx.Gas()
   txGasUsed  = candidate.Metadata.EffectiveGas(txGasLimit)
   Compute execFloor and validateFloor by walking current.Txs.

2. queueGasLimit = max(constraints.GasLimit, txGasLimit + 1)
   (oversized singleton handling: widen the per-worker limit to fit a single
    tx with tx.Gas() > constraints.GasLimit on an empty queue. Mirrors
    SequentialFillPolicy / ConflictAwarePolicy.)

3. (eWorker, eStart) = chooseExecWorker(execFloor, txGasLimit, queueGasLimit)
   If eWorker < 0: handleNoFit and return.
   eEnd = eStart + txGasUsed

4. validateFloor = max(validateFloor, eEnd + 1)
   (vWorker, vStart) = chooseValWorker(validateFloor, queueGasLimit)
   If vWorker < 0: handleNoFit and return.
   vEnd = vStart + 1

5. Commit placements:
   queues[eWorker].gasUsed = eEnd
   queues[vWorker].gasUsed = vEnd   // overwrites the line above when vWorker == eWorker
   insertPacked into current.Txs sorted by Validate.StartGas

6. Update per-worker QueueGasUsed for the emitted block's summary.
```

### Choosing a worker

Both `chooseExecWorker` and `chooseValWorker` rank candidate workers by a
shared `(gap, startGas, workerID)` lexicographic key, where:

- `startGas` is the worker's effective start gas after the relevant floor
  (and, for V, after `resolveValCollisions`).
- `gap = startGas - q.gasUsed` is the gas the worker would idle through
  to reach `startGas`.

```text
1. smallest gap wins   — workers already at/above the floor have gap 0
                         and are preferred over workers that would idle up
                         to the floor. Among floor-lifted workers, the one
                         closest to the floor wins so as little of the
                         worker's range is wasted as possible.
2. smallest startGas   — tighter overall schedule for any tie on gap.
3. smallest workerID   — deterministic tiebreak.
```

`chooseExecWorker` rejects a worker if `startGas + txGasLimit > queueGasLimit`
(worst-case E end gas overflows the per-worker budget). `chooseValWorker`
rejects if `startGas + 1 > queueGasLimit`.

### V-position collision resolver (`resolveValCollisions`)

The validateFloor catches W-conflict V dependencies. It does NOT catch
non-conflicting V pairs that happen to land at packed positions Rule 3
cannot satisfy. Three concrete hazards must be cleared:

- **Same V.startGas across workers.** Whichever sorts earlier (lower
  workerID) commits at `gas+1`, exceeding the other's Pos.
- **Candidate higher in V-sort, gap-1 from prior, candidate.workerID <
  prior.workerID.** `prior.commit = (prior.V.startGas+1, prior.workerID)`
  exceeds `candidate.V.Pos` in packed order.
- **Candidate lower in V-sort, gap-1 from prior, candidate.workerID >
  prior.workerID.** `candidate.commit = (candidate.V.startGas+1,
  candidate.workerID)` exceeds `prior.V.Pos`.

`resolveValCollisions(proposed, workerID)` binary-searches `current.Txs`
(sorted by `Validate.StartGas`) for the first prior with `Validate.StartGas
>= proposed - 1` and walks forward, bumping `proposed` past each hazard
until the next prior is more than 1 above `proposed`. Each step either
leaves `proposed` unchanged or moves it upward, so the walk is O(K) where
K is the number of priors in the local validateStart neighborhood —
typically O(1) or O(2).

Because case 1 (same V.startGas) always bumps, the final `proposed` is
unique across all priors, which keeps `insertPacked`'s `sort.Search`
well-defined.

### Mark-full and emission

When chooseExecWorker or chooseValWorker returns -1, `handleNoFit` runs:

```text
markFullForCandidate(execFloor, txGasLimit, queueGasLimit):
    for each queue q:
        if q.gasUsed < execFloor:
            continue   # floor-blocked, not naturally full
        if q.gasUsed + txGasLimit > queueGasLimit:
            q.isFull = true
```

The `q.gasUsed >= execFloor` guard is intentional. A queue blocked only by a
candidate-specific floor (q.gasUsed below execFloor) still has usable range
below the floor for *non-conflicting* future candidates with lower (or zero)
execFloor. Marking it full would force a premature emission and throw away
that capacity — particularly bad when only one queue has run far enough to
induce the high floor while others sit empty.

V is omitted from this check: validation costs 1 gas, dominated by E's
`txGasLimit` in every realistic configuration. The rare degenerate case
(`txGasLimit = 0` against a queue at the limit) falls through to deferral,
which is the correct response.

After marking, `handleNoFit` emits the current block if `allCrossQueuesFull`
returns true (with `current.Txs` non-empty) and otherwise defers the
candidate. With `current.Txs` empty AND all queues marked full, the
candidate genuinely cannot be placed — return an error so the caller does
not loop in pending replay.

## Block Tx List Order

`current.Txs` is kept sorted ascending by `Validate.StartGas` throughout
placement, so the final `flush` step (`SortByValidatePosition` followed by
`scheduleFromBlock`) sees an already-sorted slice. The schedule's `Txs[i]`
corresponds to the same-index tx in the emitted `PackedBlock.Txs`, so
`txIndex` matches V-sort order = commit order in the executor.

The prebuilt-schedule executor's parse-time precondition
`startGasOf(V(i)) > startGasOf(V(i-1))` under packed `(gas, workerID)` order
is automatic: `resolveValCollisions` ensures unique V.startGas values, and
the sort puts them in strictly increasing order.

The other parse-time precondition `startGasOf(V(i)) > startGasOf(E(i))` is
guaranteed by the universal `validateFloor = max(validateFloor, eEnd + 1)`
fold — V is always at least one gas above E.endGas regardless of which
worker hosts V.

Execution start gases are not constrained to be monotone in block tx order:
two transactions can have `E(j).startGas > E(k).startGas` while
`V(j).startGas < V(k).startGas`, because `tx_j` may take less execution
gas than `tx_k`. The block tx list follows V order, not E order.

## Schedule Emission

The policy's output is a `(PackedBlock, *blockexecutor.Schedule)` pair. The
schedule's shape is exactly `blockexecutor.Schedule` — the per-tx
`TxPlacement{Execute, Validate}` form the prebuilt-schedule executor parses
directly. Each `TxPlacement` carries the per-task `(Gas, WorkerID)` slot.

The schedule satisfies, by construction, every well-formedness condition that
`doc/done/prebuilt_schedule_deterministic_executor_design.md` requires:

- one Execute and one Validate placement per tx
- every placement's start gas is `< constraints.GasLimit` (or the
  singleton-widened `queueGasLimit`)
- worst-case end gas (`startGas + tx.Gas() + 1` for E, `startGas + 1` for V)
  is `<= queueGasLimit`
- `startGasOf(V(i)) > startGasOf(E(i))` under packed order (V floor fold)
- `startGasOf(V(i)) > startGasOf(V(i-1))` under packed order (sort
  invariant + `resolveValCollisions` uniqueness)
- Rule 3 runtime well-formedness: `V(i-1).commitCompletionPos <=
  V(i).scheduledPos` under packed order (validateFloor `+2` covers
  conflicting pairs; `resolveValCollisions` covers non-conflicting pairs)

## Storage

Emitted blocks flow through `LevelDBBlockWriter` (`tests/repack/blockdb.go`),
keyed by `reexecute.BlockKey(blockNumber)`. Schedules are written into the
same LevelDB instance under the `sch/` key prefix:

```text
scheduleKey(height) = append([]byte("sch/"), bigEndianUint64(height)...)
```

The block and schedule for the same height are written into the *same*
`database.Batch` before any size-based flush check, so a crash cannot split
the pair across batches. The schedule encoding is RLP with a leading version
byte (`0x01`) for additive forward compatibility, and uses a `taskSlotRLP`
wrapper because libevm/rlp cannot encode signed `int` (the executor's
`TaskSlot.WorkerID`).

A `decodeSchedule` helper is provided alongside `encodeSchedule` for
future readers; the existing `block_reader.go` is unchanged (its only caller
ignores schedules). When a schedule-aware reader is added later, it can
do a direct `db.Get(scheduleKey(height))` per block height — the block
iterator and the schedule keyspace do not interleave because all 8-byte
block keys sort lexicographically before any `sch/` key.

## Correctness Argument

- **Same final state as sequential execution.**
  - R-vs-W: `execFloor` ensures `E.startGas >= prior.V.endGas + 1`, so the
    candidate's MVCC start version strictly clears the predecessor's commit
    version. Predecessor's writes are visible to the candidate's reads.
  - W-vs-R: `validateFloor` ensures `V.startGas >= prior.V.startGas + 2`, so
    the candidate's commit is strictly past the predecessor's validation
    snapshot. The predecessor's re-validation sees the same value it read.
  - W-vs-W: `validateFloor` ensures `V.startGas > prior.V.startGas` strictly
    under packed order, so commit versions order monotonically — the later
    writer (in V order) wins, matching the block's own tx-list order.
- **Block tx list order matches commit order.** `current.Txs` is sorted by
  V position; `txIndex` matches V order at emit time; the executor's
  `commitVersion = (gasAtCommit, txIndex)` lexicographic compare keeps MVCC
  visibility consistent with tx order.
- **Validation chain.** Auto-satisfied by the V.startGas sort and
  `resolveValCollisions` uniqueness.
- **Rule 3 runtime.** `validateFloor` (+2 for W-conflicts) handles
  conflicting pairs; `resolveValCollisions` handles every other adjacency
  hazard (same gas across workers, gap-1 with workerID inversion in either
  direction).
- **Validation cost is uniform.** No re-execution under the placement gates,
  so every validation task contributes exactly 1 unit of worker gas.
- **Per-worker gas limit.** Each placement checks worst-case end gas
  against `queueGasLimit` before accepting.
- **Pending replay.** Candidates rejected by the policy go through the
  existing pending queue and replay mechanism unchanged; recomputed floors
  on every push protect against staleness.

## Relationship To `ConflictAwarePolicy`

The new policy is not a strict extension of `ConflictAwarePolicy`. The two
policies make different trade-offs on conflicting candidates:

- `ConflictAwarePolicy` always finds a home for a conflicting candidate by
  appending it to a conflicting queue (or, if every queue is full, emits the
  block and lets the candidate seed the next one). The price is forced
  same-worker serialization.
- The new policy may decline to place a conflicting candidate at all if no
  worker has room for it at the gated start gas, and defers it to the
  pending queue. The cross-worker E/V split lets a single block extract
  parallelism the conflict-aware policy cannot.

Workloads with no conflicts (or where the cross-worker gate fits trivially
within the per-worker gas limit) will see the new policy admit at least as
many transactions per block as `ConflictAwarePolicy`. Workloads dominated by
tight gas budgets and large conflicts may see the new policy defer
candidates that `ConflictAwarePolicy` would have squeezed into a conflicting
queue. Both policies remain available; the offline `pack` driver chooses
between them by name (`cross_worker_conflict`).

## Implementation Sketch

- `tests/repack/cross_worker_conflict_policy.go` adds
  `CrossWorkerConflictPolicy` with `Name() string` returning
  `"cross_worker_conflict"`, the placement algorithm above, and the
  collision resolver.
- `tests/repack/model.go`'s `PackedTx` widens from `{Candidate, Placement}`
  to `{Candidate, Execute, Validate}`. `SortByStartGas` continues to sort by
  Execute; a new `SortByValidatePosition` (stable) sorts by V position for
  schedule-producing policies.
- `tests/repack/policy.go`'s `PushResult` gains
  `EmittedSchedule *blockexecutor.Schedule`. `Policy.ForceEmitCurrent()`
  returns `(*PackedBlock, *blockexecutor.Schedule, error)`. Existing
  policies return `nil` for the schedule slot.
- `tests/repack/builder.go`'s `EmittedBlock` carries
  `Schedule *blockexecutor.Schedule`; `TxnBatchAssembler.EmitCurrent` and
  `packedBlockBuilder.EmitCurrent` widen to thread it through. Downstream
  consumers treat a nil schedule as "use the executor's algorithmic
  scheduling".
- `tests/repack/blockdb.go`'s `BlockWriter.WriteBlock` widens to take
  `*blockexecutor.Schedule`. The LevelDB implementation writes the
  schedule into the same batch as the block under `sch/<bigEndian
  height>`. RLP encoding uses a 1-byte version prefix and a `taskSlotRLP`
  wrapper to handle signed-int `WorkerID`.
- `tests/repack/pack/main.go` registers the new policy name.

## Testing

- `tests/repack/cross_worker_conflict_policy_test.go` covers:
  - all three conflict directions (R-vs-W on E.startGas; W-vs-W and W-vs-R
    on V.startGas)
  - oversized singleton admission via `queueGasLimit` widening
  - per-worker gas-limit check using `tx.Gas()`, not speculative `GasUsed`
  - "no same-queue fallback": conflicting candidate that does not fit
    anywhere is deferred and surfaces via `ForceEmitCurrent` later
  - block tx list strictly sorted by V position under packed order
  - tie-break by worker ID at equal `q.gasUsed`
  - conflict floor recomputed after flush (no stale `minStartGas`)
  - per-tx (not per-queue-union) conflict gating: an unrelated later write
    on the same worker as an earlier R-vs-W predecessor does not over-gate
    a candidate that only conflicts with the earlier predecessor
  - schedule encode/decode round-trip
  - emission saturation: all queues marked full triggers `EmittedBlock`
- `tests/microbench/repack_cross_worker_prebuilt_test.go` exercises the
  end-to-end path: build blocks with `CrossWorkerConflictPolicy`, install
  schedules via `blockexecutor.SetCurrentSchedule`, run on the prebuilt
  executor, and compare receipts against the algorithmic deterministic
  MVCC executor. Both a heavily-conflicting and a fully-independent
  workload are covered.

## Open Questions

- **Commit-side scheduler gas.** This design assumes `EstimateCommitGas()`
  is `0`. When the deferred-root follow-up gives commit work non-zero
  scheduler gas, the policy needs a per-tx commit-gas estimate (added to
  `TxMetadata`) and updated per-worker accounting:
  `queueGasUsed[w] += tx.GasUsed + commitGas + 1` per placement, with
  matching changes to the worst-case end-gas reservation. Until that
  lands, the policy and the executor agree on a 1-gas validation cost.
- **Validation read costs.** The MVCC block state's
  `chargeValidationRead` is gated behind
  `vm.AlignSchedulerGasWithExecutionTime` (default `false`). If the
  alignment flag flips to `true` in production, validation will charge
  additional scheduler gas per read in the read set, and the policy will
  start under-budgeting. A `ValidationReadCost` term must then be folded
  into the per-tx gas accounting alongside the commit-gas item above.
- **Schedule format versioning.** The single-byte version prefix on the
  RLP payload is enough for additive changes. A breaking change should
  use a separate key namespace (e.g., `sch2/`) instead of in-place
  migration.
- **Schedule-aware block reader.** `block_reader.go` is intentionally
  unchanged from the schedule-less era; its only caller does not need
  schedules. A future schedule-aware variant can `db.Get(scheduleKey(h))`
  per height, taking advantage of the block-keyspace / `sch/`-keyspace
  lex-order separation.
