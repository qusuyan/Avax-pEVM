# Cross-Worker Policy: Interval-Based Packing Design

## Status

Implemented. Extends `CrossWorkerConflictPolicy` (see
`doc/done/cross_worker_conflict_policy_design.md`) to track each worker's
schedule as a list of placed `[startGas, endGas)` intervals instead of a
single monotone `gasUsed` watermark. The change improves block utilization
on conflict-heavy workloads where a high conflict floor would otherwise
strand the gas range below the floor on every queue.

## Motivation

Today every per-worker queue tracks one scalar:

```text
crossQueueState.gasUsed   // end of the latest task placed on this worker
```

Placements append above this watermark. When a candidate is dragged upward
by a conflict floor — `execFloor` from an R-vs-W predecessor or
`validateFloor` from a W-vs-W / W-vs-R predecessor — its E (and its V) land
near the floor and the queue's watermark jumps to that floor's far end.
Every subsequent placement on the queue must start at or above the new
watermark, even if it is a non-conflicting candidate that *could* have fit
in the now-stranded `[0, floor)` window.

Symptom on real workloads: a single conflicting transaction near the end
of a packing window can ratchet every queue past `floor + txGasUsed`,
leaving the lower range unused. The result is fewer transactions per
emitted block than the queue-based conflict-aware policy (since removed)
admitted, even though the cross-worker policy is supposed to win on conflict
density.

The fix is to stop treating a queue as a monotone clock and start treating
it as a *schedule* — a sorted set of placed intervals on the worker, with
free gaps between them that future placements can fill in any order.

## Goals

- Reclaim the gas range below a conflict-induced floor for future
  non-conflicting candidates.
- Preserve the cross-worker policy's correctness contract: no validation
  re-executions; emitted schedules pass the prebuilt-schedule executor's
  parser; commit order matches V-sort under packed `(gas, workerID)`.
- Keep the per-tx conflict-tracking model unchanged (still walk per-tx
  records for `execFloor` / `validateFloor`).

## Non-Goals

- Change the schedule storage format, the executor, or the round-trip
  encoding.
- Re-order *committed* transactions. The block's commit order is still the
  V-sort, computed from the final placements at emit time.
- Cross-block packing (e.g., moving txs across the emit boundary).

## Background

The prebuilt-schedule executor partitions a `Schedule` into per-worker
queues sorted by `Gas` ascending and runs each queue in that order
(`prebuilt_schedule_executor.go:parseSchedule`). Between two adjacent tasks
on a worker, the executor's *Rule 1* silently advances the worker's
top-level gas to the next task's scheduled `Gas`
(`prebuilt_schedule_executor.go:advanceToScheduledStart`). The executor
does not care whether the gap exists because the policy ratcheted a
watermark or because the policy left a hole that other tasks fill on
different workers; it just runs the queue in gas order.

So as long as the emitted schedule has, per worker, non-overlapping tasks
sorted by `Gas`, the executor is happy. The current scalar-watermark model
is one way to produce such a schedule; an interval-based model is another,
and admits strictly more layouts.

## Design

### Per-queue state becomes an interval list

```go
type queueEntry struct {
    startGas uint64
    endGas   uint64  // exclusive; reserved against worst-case overrun
}

type crossQueueState struct {
    workerID int
    tasks    []queueEntry  // sorted ascending by startGas, non-overlapping
    isFull   bool
}
```

`tasks` is kept sorted by `startGas` via binary-search insertion. Two
entries never overlap (the placement algorithm checks this before
inserting). The legacy `gasUsed` scalar disappears; the previous "next
free gas" reading is replaced by `tasks[len(tasks)-1].endGas` (or the
high end of whichever gap the placement search picks).

`endGas` reflects the worst-case end of the task that consumed the slot:

- For an `E` task that consumed `txGasUsed` speculative gas, `endGas =
  startGas + txGasUsed`. The next placement only sees `txGasUsed`
  reserved, just like today. (The worst-case-vs-actual divergence is the
  same hazard the existing policy already manages; runtime Rule 1
  surfaces a real overrun.)
- For a `V` task, `endGas = startGas + validationGasPerTx`.

### Per-tx record decouples from the queues

The conflict-floor pass still walks per-tx records to find the latest
R-vs-W / W-vs-W / W-vs-R predecessor. That data lives off the queues so
the queue is just "where's a free slot" bookkeeping:

```go
type CrossWorkerConflictPolicy struct {
    constraints     Constraints
    queues          []crossQueueState
    placed          []PackedTx  // sorted ascending by Validate.StartGas
    currentGasLimit uint64      // widened per-worker limit for oversized singletons
}
```

`placed` is the single accumulator: PushCandidate appends to it (kept
sorted by `Validate.StartGas` via `insertPlaced`); the conflict-floor pass
walks it for predecessors; `flush` materializes `PackedBlock.Txs` from it.
There is no separate "current block" field.

### Gap search

Given a worker `w`, a floor `lo`, and a required reservation size
`size`, the gap search returns the smallest `startGas >= lo` such that
the interval `[startGas, startGas + size)` does not overlap any entry in
`w.tasks` and `startGas + size <= queueGasLimit`. Algorithm:

1. Treat `[0, queueGasLimit)` as the worker's address space. The free
   gaps are the complement of `w.tasks` inside this space.
2. Binary-search `w.tasks` for the first entry whose `endGas > lo`. Call
   it the *candidate predecessor*. (If none, the first free gap starts
   at `lo`.)
3. Define the proposed start as `max(lo, prev.endGas)`, where `prev` is
   the candidate predecessor (or none ⇒ `prev.endGas = 0`).
4. Let `next` be the entry immediately after `prev` in `w.tasks` (or
   none ⇒ `next.startGas = queueGasLimit`).
5. If `proposedStart + size <= next.startGas`: the gap fits. Return
   `proposedStart`.
6. Otherwise advance: `prev := next`, repeat from step 3.
7. If we run off the end of `w.tasks` without finding a fit, return
   `not-found` — the worker cannot host this task at floor `lo` with
   reservation `size`.

This is **first-fit**. It maintains O(K) per worker per placement where
K is the number of intervals on that worker. With binary search to find
the starting position, the *expected* cost is O(log K) for the common
"just append at the end" case.

(Best-fit and worst-fit are easy variants; we will start with first-fit
and revisit only if profiles show pathologies.)

### Placement algorithm

For each candidate `c`:

1. Compute `execFloor` and `validateFloor` exactly as today by walking
   `p.placed` for R-vs-W, W-vs-W, W-vs-R conflicts.

2. `queueGasLimit = max(constraints.GasLimit, c.Tx.Gas() + validationGasPerTx)`
   (oversized-singleton handling).

3. **Choose E worker.** For each worker `w`:

   - `gap = findGap(w.tasks, lo=execFloor, size=c.Tx.Gas())`. Use
     `tx.Gas()` as the worst-case reservation, matching today's policy.
   - Skip the worker if no gap fits.
   - Rank by `(gap_start - prev.endGas, gap_start, workerID)` —
     least wasted gas, then tightest start, then deterministic
     tiebreak. Same ranking as today; only the input to `gap` differs.

   The winning worker yields `(eWorker, eStart)`; `eEnd = eStart + c.txGasUsed`.

4. **Fold `eEnd + 1` into `validateFloor`** so V always clears E in
   packed order regardless of which worker hosts it. Unchanged from
   today. Because `validateFloor > eEnd` after the fold, V's gap search
   on `eWorker` will start strictly past the E interval — so we do *not*
   tentatively insert E into `eWorker.tasks` before the V search. Both
   reservations are committed atomically once V is known to fit.

5. **Choose V worker.** For each worker `w`:

   - `(start, gap, ok) = findValGap(w.tasks, lo=validateFloor, queueGasLimit, w.workerID)`.
     `findValGap` extends `findGap`'s gap walk with an inner bump loop
     that applies `resolveValCollisions` at each candidate start, advancing
     to the next gap when a Rule 3 bump pushes the proposal past the
     current gap's upper edge.
   - Skip the worker if `ok` is false.
   - Rank by the same `(gap, start, workerID)` tuple as `chooseExecWorker`.

   The winner yields `(vWorker, vStart)`; `vEnd = vStart + 1`.

6. Commit the placements (only after both E and V are known to fit):

   - Insert `[eStart, eEnd)` into `queues[eWorker].tasks`.
   - Insert `[vStart, vEnd)` into `queues[vWorker].tasks`.
   - Append a `PackedTx{Candidate: c, Execute: ..., Validate: ...}` to
     `p.placed` via `insertPlaced` (sort-insertion by `Validate.StartGas`).

   A V-failure path (no worker accepts) mutates no queue state at all —
   it falls through to `handleNoFit` which decides between deferral and
   block emission.

### Mark-full and emission

`markFullForCandidate` no longer asks "does the worker's watermark plus
worst-case overflow the budget?" — that question doesn't make sense when
the worker is no longer monotonically advancing. The new question is:
*is the queue saturated regardless of which gap a future candidate would
target?*

A queue is marked full only when **no gap anywhere on the queue can host
the current candidate's worst-case `tx.Gas()` reservation**. The
implementation has two complementary cases:

- *Fast path.* If `q.maxEnd() < execFloor`, the queue's own scheduling
  clock has not yet reached the candidate's floor at all. The entire
  `[0, queueGasLimit)` range remains open for future candidates with a
  lower conflict floor, regardless of size. Skip — do not mark full.

- *General check.* Otherwise, run `findGap(q.tasks, lo=0, size=tx.Gas(),
  queueGasLimit)` — searching the *whole* queue, not just at or above
  `execFloor`. Mark full only if no gap fits anywhere. Sub-floor gaps
  invisible to the current candidate (whose `execFloor` pins it higher)
  remain available for future candidates with a lower conflict floor.

Emission still triggers when every queue is `isFull`. Unchanged from
today.

### Flush

```go
func flush():
    block := PackedBlock{
        GasLimit:     max(constraints.GasLimit, currentGasLimit),
        Txs:          copy of p.placed,
        QueueGasUsed: [maxEnd(q) for q in queues],
    }
    block.SortByValidatePosition()  // stable; p.placed is already sorted
    schedule := scheduleFromBlock(&block)
    resetCurrent()  // wipes queues, placed, currentGasLimit
    return block, schedule
```

`p.placed` is already kept sorted by `Validate.StartGas` via
`insertPlaced`, so the stable `SortByValidatePosition` pass at flush time
is effectively a no-op against that primary key; it exists to apply the
full `(StartGas, WorkerID, Sequence)` tiebreak in case the per-step
uniqueness invariant ever weakens. The schedule emission walks the sorted
block; the per-worker queues in the emitted `Schedule` are derived by
`parseSchedule` at the executor side, which sorts each worker's tasks by
`Gas` — picking up the interval ordering for free.

## Correctness Argument

The change is internal to the policy. The contract with the executor is
identical:

- **Parser preconditions** (`V(i).Pos > V(i-1).Pos`, `V(i).Pos > E(i).Pos`
  under packed total order): satisfied by the V-sort at emit time, plus
  the existing `validateFloor = max(validateFloor, eEnd + 1)` fold and
  `resolveValCollisions`.
- **Rule 3 runtime well-formedness**: `resolveValCollisions` still bumps
  V positions to avoid same-gas / gap-1 hazards, walking *all* prior V
  records regardless of which worker they sit on.
- **MVCC R-vs-W visibility**: still gated by `execFloor = prior.V.startGas + 2`.
- **No re-execution**: still gated by `validateFloor` for W-vs-W and
  W-vs-R conflicts.
- **Per-worker gas-limit**: every gap search rejects positions where
  `start + size > queueGasLimit`. Both the E task (size = `tx.Gas()`)
  and the V task (size = 1) check independently.

The new degree of freedom — placing a non-conflicting future candidate
into a queue's `[0, floor)` window — does not change any of those
properties because the candidate's interval, the next interval (the
floor-induced placement above it), and any third interval all sit on the
same worker but never overlap. Rule 1 advances through the gas-axis
gaps between them silently.

The emit-time V-sort is what makes the block's tx list match commit
order; that sort runs over `p.placed` after all placements, so out-of-
order insertion (across or within workers) cannot perturb the sort.

## Implementation Notes

The implementation lives in
`tests/repack/cross_worker_conflict_policy.go`. Key building blocks:

- **`queueEntry`** — `{startGas, endGas}` half-open interval; one per
  placed task footprint.
- **`crossQueueState`** — `{workerID, tasks []queueEntry, isFull bool}`.
  `tasks` is sorted ascending by `startGas`, no overlaps. `maxEnd()`
  returns the highest `endGas` (or 0 if empty) — the legacy `gasUsed`
  watermark is now this derived quantity.
- **`findGap(tasks, lo, size, queueGasLimit)`** — pure function. Binary
  search for the first task with `endGas > lo`, then a monotone forward
  walk that tries each gap and either fits or advances to the next.
  Returns `(startGas, gap, ok)` where `gap = startGas - prev.endGas`.
- **`findValGap(tasks, lo, queueGasLimit, workerID)`** — the V-side
  analogue. Same outer walk as `findGap`, but with an inner bump loop
  that runs each candidate start through `resolveValCollisions` and
  advances to the next gap if a Rule 3 bump pushes the proposal past
  the current gap's upper edge.
- **`insertTask(startGas, endGas)`** — `sort.Search`-inserts into
  `tasks`; panics on overlap with neighbours (a policy bug, not a
  runtime condition, because callers go through `findGap` first).
- **`chooseExecWorker` / `chooseValWorker`** — single-pass over
  `p.queues`, calling `findGap` / `findValGap`, ranking by
  `(gap, startGas, workerID)`. Both return `workerID = -1` on no-fit.
- **`PushCandidate`** — compute floors → pick E worker → fold
  `eEnd + 1` into `validateFloor` → pick V worker → if either fails,
  call `handleNoFit` *without* having mutated any queue state → on
  full success, insert both intervals and append to `p.placed`.
- **`markFullForCandidate`** — fast path on `maxEnd() < execFloor`, then
  a whole-queue `findGap(tasks, 0, tx.Gas(), queueGasLimit)` to preserve
  sub-floor capacity for future low-floor candidates.
- **`flush`** — builds `PackedBlock` from `p.placed`, runs the
  packed-position sort, generates the schedule, and resets state.

## Testing

Tests prefixed `TestCrossWorkerInterval*` in
`tests/repack/cross_worker_conflict_policy_test.go` exercise the
refinement:

- *Sub-floor reuse on the placement path.*
  - `FillsSubFloorGapForNonConflictingCandidate` — high-floor conflicter
    runs the queue past floor; a small non-conflicting candidate lands
    in the sub-floor gap rather than above the first conflicter.
  - `SecondConflicterFitsBelowFirstConflicter` — staggered conflicts let
    the second conflicter slot below the first's V.
  - `SkipAllowsLaterCandidateBelowFloor` — end-to-end: a deferred
    high-floor candidate does *not* mark queues full, and a later
    non-conflicting candidate uses the sub-floor space.

- *Mark-full behavior.*
  - `MarkFullChecksSubFloorGaps` — direct hand-crafted queue state
    proves that markFullForCandidate considers sub-floor gaps (not
    marked full when one fits) and still marks full when nothing fits
    anywhere.

- *Gap-search primitives.*
  - `FindGapDirect` — table-driven cases including empty queue, floor
    inside a task, gap-too-small below, adjacency walk past zero-gap
    intervals.

- *Invariants.*
  - `QueueIntervalsAreNonOverlapping` — long mixed workload, every
    queue's task list is sorted and non-overlapping.
  - `InsertTaskPanicsOnOverlap` — pins the panic guard.
  - `VFailureLeavesQueueUntouched` — V-failure path mutates no queue
    state.
  - `InsertPlacedSortsByValidateStart` — `p.placed` stays sorted by
    `Validate.StartGas` regardless of insertion order.
  - `CurrentGasLimitWidens` — oversized singletons widen the emitted
    block's gas limit.
  - `QueueGasUsedReflectsMaxEnd` — `flush` reports `maxEnd` per worker.
  - `SchedulePassesParserRule3` — non-trivial mixed workload yields a
    schedule whose pairs satisfy V(i).Pos > V(i-1).Pos and V(i).Pos >
    E(i).Pos under packed total order.

- *End-to-end (`tests/microbench/repack_cross_worker_prebuilt_test.go`)*:
  Both pre-existing cross-worker tests route the policy's schedule
  through the real `parseSchedule` and the prebuilt-schedule executor,
  asserting parity of receipts versus the algorithmic deterministic
  executor and zero re-executions.

## Open Questions

- **Best-fit vs first-fit.** First-fit is what shipped. The cost of a
  wasted gap is bounded (next placement can also use it). Best-fit may
  be worth a follow-up benchmark on conflict-heavy workloads.

- **Commit-side scheduler gas.** Still assumes `EstimateCommitGas() = 0`
  and `validationGasPerTx = 1`. When commit gas becomes non-zero, the
  V-side `size` in `findValGap` must grow accordingly; otherwise the
  interval model has no special interaction with that follow-up.
