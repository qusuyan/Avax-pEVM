# Conflict-Aware Policy: Schedule Emission Design

## Status

**Done** (implemented and reviewed). `ConflictAwarePolicy` emits a *valid*
`blockexecutor.Schedule` using **co-location placement**: E and V land on
the same worker, the worker is the **busiest queue that conflicts** with
the candidate (highest `gasUsed` among conflicting queues), E is appended
at that worker's watermark, and V sits right after E. There are **no
per-tx conflict floors** — co-location alone orders a candidate after all
its conflicting predecessors. The only cross-worker adjustment is
`resolveValCollisions`, which bumps V off a gas slot already taken by
another worker's V (a Rule 3 commit-ordering hazard, independent of
conflicts). Verified by the policy unit tests in
`conflict_aware_policy_test.go` (including a multi-queue conflict that
pins the candidate to the busiest conflicting queue and confirms its E
clears a conflicting predecessor on a *different* queue) and the
end-to-end `repack_conflict_aware_prebuilt_test.go`, which runs the
emitted schedules on the prebuilt deterministic MVCC executor with zero
re-executions and receipts matching the algorithmic executor.

Previously the policy produced only exec placements and returned `nil`
for the schedule — the prebuilt-schedule executor refused such blocks and
the algorithmic executor took over.

## Motivation

`ConflictAwarePolicy` consistently produces more compact blocks than
`CrossWorkerConflictPolicy` on the workloads we've profiled:

- Its `pickQueue` heuristic — "place a candidate on the busiest queue
  that conflicts with it" — funnels conflict chains onto a
  single worker. The chained candidates serialize naturally on that
  worker's gas axis with no cross-queue floor lift.
- `cross_worker_conflict` chooses the E worker and V worker
  *independently*. When a conflict spans two queues, both `execFloor` and
  `validateFloor` lift the chosen workers' placements upward, leaving
  idle ranges below.

Originally that compactness was "free" only because `conflict_aware` did
not satisfy the prebuilt-schedule executor's `parseSchedule`
preconditions:

1. **No V tasks were emitted.** `PackedTx.Validate` was the zero
   placement, so the policy returned a `nil` schedule and the executor
   fell back to its algorithmic scheduler (which re-derives the V order at
   runtime).
2. **Only R-vs-W was detected.** W-vs-W and W-vs-R did not gate placement,
   so cross-queue write/read collisions could land out of order — fine
   under algorithmic execution, but a Rule 3 violation under a prebuilt
   schedule.

We wanted the compactness advantage *and* a valid schedule. This doc
describes the extension to `conflict_aware` that achieves both (now
implemented — see Status).

## Goals

- Emit a `*blockexecutor.Schedule` from `PushCandidate` / `ForceEmitCurrent`
  that `parseSchedule` accepts and the prebuilt-schedule deterministic
  MVCC executor runs end-to-end with zero re-executions, just like
  `cross_worker_conflict` already does.
- Preserve the current `pickQueue` heuristic and the "append at the
  queue's watermark" placement — the source of conflict_aware's
  compactness — wherever possible.
- Handle all three conflict directions (R-vs-W, W-vs-W, W-vs-R) so the
  emitted schedule's V order satisfies Rule 3 across workers.

## Non-Goals

- Change the schedule storage format, the executor, or the round-trip
  encoding. (Same as cross_worker's interval refactor.)
- Replace `pickQueue`'s "busiest conflicting queue" co-location heuristic
  with cross_worker's gap-based ranking and per-tx conflict floors.
  Keeping the two policies' placement *strategies* distinct is what makes
  the A/B comparison meaningful.
- Cross-block packing or pre-flush reordering.

## Background

For each candidate the prebuilt-schedule executor requires (see
`cross_worker_conflict_policy_design.md`):

- **R-vs-W**: `cand.E.startGas >= prior.V.startGas + 2` when `cand`
  reads what `prior` wrote.
- **W-vs-W / W-vs-R**: `cand.V.startGas >= prior.V.startGas + 2` when
  `cand` writes something `prior` wrote or read.
- **Rule 3 runtime**: for V positions sorted by packed `(gas, workerID)`,
  `V(i-1).commitCompletionPos <= V(i).Pos`. Three concrete hazards:
  same-gas across workers, gap-1 with workerID inversion either way.
- **E < V**: every candidate's `V.Pos > E.execCompletionPos`, which on
  the same worker reduces to `V.startGas >= E.endGas + 1`.

`cross_worker_conflict` satisfies R-vs-W / W-vs-W / W-vs-R by computing
explicit per-tx floors and lifting each task to them. `conflict_aware`
satisfies the *same* orderings a different way — by **co-location**:
placing a conflicting candidate on the busiest queue that conflicts with
it, appended at the watermark, makes the candidate's E start after every
conflicting predecessor's V without computing any floor (see Correctness
Argument). The only ordering it cannot get from co-location
is the cross-worker Rule 3 commit hazard between *independent* txns on
different workers, which `resolveValCollisions` handles.

## Design

### Same-worker placement of E and V

For each admitted candidate we place **both** E and V on the *same*
queue picked by `pickQueue`. V immediately follows E with a 1-gas idle
buffer:

```
queue w:  ... [E.startGas, E.endGas) [V.startGas, V.startGas+1) ...
                                ^
                                |
                       V.startGas = E.endGas + 1   (clears E in packed order)
```

Its main benefit beyond simplicity: a conflict chain on a single queue
stays on that queue, the source of `conflict_aware`'s compactness. When V
lands flush after E the queue's watermark advances by `E.size + 3` per
candidate — E, a 1-gas idle before V (clears E's execution-completion
position), the 1-gas V, and a 1-gas trailing gap so a conflicting
successor appended here starts at `V.startGas + 2` and clears this tx's
commit version.

### Data structures

```go
type ConflictAwarePolicy struct {
    constraints Constraints
    queues      []conflictAwareQueueState
    placed      []PackedTx        // sorted by Validate.StartGas (sort-insertion), for
                                   // resolveValCollisions + block materialisation
    currentGasLimit uint64
}

type conflictAwareQueueState struct {
    workerID int
    gasUsed  uint64    // scalar watermark: where the next E on this worker lands
    isFull   bool
    writeSet AccessSet // union of write keys of txns placed on this worker
    readSet  AccessSet // union of read keys of txns placed on this worker
}
```

There is **no** per-key conflict-floor index (cross_worker's structure):
co-location does not compute floors. The per-queue `writeSet` / `readSet`
unions are the **primary** placement input — `pickQueue` reads them
directly and never scans `placed` for conflicts. `placed` is kept only
for `resolveValCollisions` (binary search, so it is sort-inserted by
`Validate.StartGas`) and for `flush` to materialise the block.

### `pickQueue` — busiest conflicting queue

```go
func (p *ConflictAwarePolicy) pickQueue(cand Candidate) (idx int, hasConflict, ok bool)
```

Test the candidate against each queue's `writeSet` / `readSet` unions
(O(K·workers), no scan of `placed`):

```go
func (q *conflictAwareQueueState) conflicts(cand Candidate) bool {
    return Overlaps(cand.Metadata.ReadSet,  q.writeSet) ||  // R-vs-W
           Overlaps(cand.Metadata.WriteSet, q.writeSet) ||  // W-vs-W
           Overlaps(cand.Metadata.WriteSet, q.readSet)      // W-vs-R
}
```

If any queue conflicts, return the **busiest** of them — the conflicting
queue with the highest `gasUsed`. Its watermark dominates every
conflicting predecessor's V (see Correctness Argument), so appending E
there orders the candidate after all of them. `hasConflict = true`.
Selection is by `gasUsed` alone (`isFull` is ignored): the busiest
conflicting queue is the *only* safe target, so a conflicting candidate is
**never relocated** to a less-loaded conflicting queue (which might not
clear every conflict) or to a non-conflicting queue (which has no ordering
relative to the conflicts). If it cannot fit the busiest conflicting
queue, it is deferred.

If no queue conflicts: return the least-loaded queue not yet marked full
(ties broken by lowest worker ID). `ok = false` only when a
non-conflicting candidate finds every queue full.

The unions are *exact* — an overlap means some placed tx on that queue
genuinely conflicts in that direction — so no `placed` scan is needed to
confirm a conflict or to pick the queue.

### Placement algorithm

For each candidate `c`:

1. **Pick the queue** via `pickQueue` (above). For a conflicting
   candidate this is the busiest conflicting queue; otherwise the
   least-loaded queue.
2. **Append E at the watermark.** `eStart = q.gasUsed`,
   `eEnd = eStart + txGasUsed`. No floor lift — the watermark of the
   chosen queue already clears all conflicting predecessors.
3. **Place V right after E.** `vStart = resolveValCollisions(placed,
   eEnd + 1, q.workerID)`; `vEnd = vStart + validationGasPerTx`. The
   `eEnd + 1` is the 1-gas idle that clears E's execution-completion
   position (the E < V requirement); `resolveValCollisions` only bumps it
   when another worker's V already occupies that slot (Rule 3).
4. **Fit check — two invariants (regression-tested per cross_worker
   commit b34d46725).** A tx has *two distinct* gas footprints:
   - the **consensus-gas reservation** is the worst case `txGasLimit`
     (= `tx.Gas()`); `perWorkerGasAdmission` reserves this and rejects at
     commit time if `tx.Gas() > remainingGas`;
   - the **installed footprint** that advances the watermark is the
     (usually smaller) `txGasUsed` (= `EffectiveGas`).

   Both must fit under `queueGasLimit`:
   - **(1) E worst case:** `eStart + txGasLimit <= queueGasLimit`.
   - **(2) E+V installed footprint at the tail:** `vEnd <= queueGasLimit`
     (after the Rule 3 bump). This also covers the stipend-inflated case
     `txGasUsed > txGasLimit`.

   If either fails: a *conflicting* candidate marks only its (forced)
   queue full and defers; a *non-conflicting* candidate marks every queue
   that cannot host it. Then if every queue is full, emit the current
   block; otherwise defer the candidate.
5. **Commit.** Append `PackedTx{Execute, Validate}` to `placed`
   (sort-insertion by `Validate.StartGas`), fold the candidate's accesses
   into `q.writeSet` / `q.readSet`, and advance the watermark:
   `q.gasUsed = vEnd + 1`. The trailing `+1` leaves a 1-gas gap so a
   conflicting successor appended here starts at `V.startGas + 2`,
   clearing this tx's commit version.

Every candidate costs one O(K·workers) pass over the queue unions plus a
binary search in `resolveValCollisions`. `placed` is never scanned for
conflicts, and there is no interval search.

### `resolveValCollisions` is reused as-is

Same function as `cross_worker_conflict`'s. It reads `placed` to find
prior Vs whose position would conflict with `vStart` under the
executor's Rule 3 runtime check, and bumps `vStart` upward. The
function operates on `placed` regardless of which worker a prior V
sits on, so it works without modification.

Bumping `vStart` may push it past `queueGasLimit` — the fit check in
step 4 catches that.

It is a package-level helper `resolveValCollisions(placed []PackedTx,
proposed uint64, workerID int) uint64` (lifted out of
`CrossWorkerConflictPolicy` so both policies share it). It is the *only*
piece of cross-worker machinery `conflict_aware` retains, and it handles
the cross-worker V commit-ordering hazard (Rule 3) — not conflict
ordering, which co-location handles.

### Mark-full, widening, and emission

A queue is marked full when, at its current watermark, it cannot host the
candidate under *either* invariant of the step-4 fit check (E worst-case
reservation `gasUsed + txGasLimit`, or the installed E+V footprint). A
scalar-watermark queue has no sub-watermark room to reclaim, so this is
the only fullness criterion. A *conflicting* candidate that does not fit
marks only its forced queue full (it cannot move elsewhere); a
*non-conflicting* candidate marks every queue that cannot host it
(recomputing the footprint from each queue's own `gasUsed`).

The mark-full footprint is the *un-bumped* `gasUsed + txGasUsed + 1 +
validationGasPerTx` — it ignores any Rule 3 `resolveValCollisions` bump
that the real placement might add. So in the rare case a bump would push V
past the limit, a queue can be left un-marked and the candidate deferred
rather than triggering an emit. That is an efficiency wrinkle, not a
correctness issue: the builder's force-emit at a lookahead/Finish boundary
still flushes the block. (`cross_worker`'s `markFullForCandidate` makes the
same approximation.)

**Oversized-singleton widening** (same as cross_worker, and the same as
`conflict_aware` does today for E): when `queueGasLimit < txGasLimit +
validationGasPerTx`, widen `queueGasLimit = txGasLimit +
validationGasPerTx` for this candidate so a too-big singleton can land
on an empty queue instead of looping in pending replay. The widening
tracks **`txGasLimit` only** (not `txGasUsed`), so it stays in lockstep
with the block-level `header.GasLimit` widening that `builder.go`
performs against the same `tx.Gas()` value (`tx.Gas() * NumWorkers`).
Widening past `txGasLimit` would let the policy schedule a task at a
worker-gas position the executor cannot satisfy, since
`perWorkerGasAdmission`'s `initialGas` is only widened by that amount and
its commit-time check `tx.Gas() > remainingGas` would then fail. (The
`+ validationGasPerTx` term is what the V-emitting design adds over
today's E-only widening, to leave room for V.)

When every queue is full, emit the current block (unchanged from today).

Sub-watermark capacity (the analogue of cross_worker's interval
refinement) is **not** exploited: `conflict_aware` is a scalar-watermark
policy by design. The compactness it gains by funneling conflicts to a
single queue is independent of the sub-watermark gap question.

### Schedule emission

At flush time, materialise the schedule the same way
`cross_worker_conflict` does (`scheduleFromBlock`): sort `placed` by
`Validate.StartGas` (packed), then translate each `PackedTx` into a
`TxPlacement{Execute, Validate}` pair. Since V always sits on the same
worker as E, V's workerID equals E's workerID — but the schedule
encoding is the same regardless.

`flush` resets `queues`, `placed`, and `currentGasLimit`. Follow
cross_worker's reset exactly (commit 48e3c638a): call `clear(p.placed)`
*before* `p.placed = p.placed[:0]`, otherwise the truncated backing
array's tail slots keep pinning the just-emitted block's `Candidate`s
(each holds `txState -> blockState` and a receipt) until overwritten — a
per-block memory leak.

## Correctness Argument

Co-location replaces explicit floors. The load-bearing claim:

> **Claim.** When a conflicting candidate is appended at the watermark of
> the **busiest conflicting queue** (highest `gasUsed` among queues whose
> union conflicts with it), the candidate's E starts at or above
> `prior.V.startGas + 2` for *every* conflicting predecessor `prior`.

*Proof.* Let `Qb` be the busiest conflicting queue; the candidate is
placed there with `eStart = Qb.gasUsed`. Take any conflicting predecessor
`prior`, placed on queue `Qp`. Since the candidate conflicts with `prior`,
it shares a key with `prior` in a conflict direction, and that key is in
`Qp`'s union (every tx's keys fold into its queue's union) — so `Qp` is
itself a conflicting queue. Every tx on `Qp` advanced its watermark to
`V.endGas + 1` past itself and the watermark only grows, so
`Qp.gasUsed >= prior.V.endGas + 1 = prior.V.startGas + 2` (since
`validationGasPerTx == 1`). And `Qb` is the busiest conflicting queue, so
`Qb.gasUsed >= Qp.gasUsed`. Therefore
`eStart = Qb.gasUsed >= Qp.gasUsed >= prior.V.startGas + 2`. ∎

The key step is that *the queue holding any conflicting predecessor is a
conflicting queue*, so its watermark is bounded by `Qb`'s — which is why
"busiest conflicting queue" suffices even though it is selected from the
unions alone, without knowing which individual tx has the highest V.

From this the executor's invariants follow:

- **R-vs-W** (`cand.E.startGas >= prior.V.startGas + 2`): the Claim.
- **W-vs-W / W-vs-R** (`cand.V.startGas >= prior.V.startGas + 2`):
  `cand.V.startGas >= cand.E.endGas + 1 > cand.E.startGas >=
  prior.V.startGas + 2` by the Claim.
- **E < V** (`cand.V.startGas >= cand.E.endGas + 1`): step 3 places V at
  `eEnd + 1` (or higher after the Rule 3 bump).
- **Rule 3 runtime** (commit-completion of one V does not exceed the next
  V's Pos): `resolveValCollisions` in step 3 — the only hazard
  co-location cannot prevent, because it arises between *independent* txns
  on different workers whose V tasks happen to land on the same gas.

The `+2` is `prior.V.endGas + 1`, which clears the predecessor's
committed MVCC version `(V.endGas, txIndex+1)` regardless of worker IDs
(see `statedb_mvcc_block_state.go`'s strict `newestBefore` and the
commit's `txIndex+1` lower bits).

**Why a conflicting candidate must not be relocated.** The Claim relies on
landing on the *busiest* conflicting queue. A *less-loaded* conflicting
queue need not clear every conflict (its watermark can be below a
conflicting V on a busier queue), and a *non-conflicting* queue has no
ordering relation to the conflicts at all. So a conflicting candidate that
does not fit the busiest conflicting queue is deferred, never placed
elsewhere. (An earlier draft that fell back to the least-loaded queue
produced stale reads and re-executions — that was the bug this rule
fixes.)

The degree of freedom we give up vs `cross_worker`: E and V are pinned to
the busiest-conflicting worker rather than chosen to minimise idle gas.
The price is a possibly higher watermark on that worker; the benefit is a
floor-free placement loop, decided from the per-queue unions alone, whose
only cross-worker bookkeeping is the Rule 3 V bump.

## Comparison with `cross_worker_conflict`

| Aspect                       | conflict_aware (this doc)            | cross_worker_conflict (interval) |
|------------------------------|--------------------------------------|----------------------------------|
| Per-queue state              | scalar `gasUsed`                     | interval list `tasks`            |
| Worker selection for E       | busiest conflicting queue (append)   | gap-ranking `chooseExecWorker`   |
| Worker selection for V       | same worker as E                     | independent `chooseValWorker`    |
| Conflict ordering            | co-location via per-queue unions     | per-tx floors (per-key index)    |
| Cross-worker V Rule 3 bump   | `resolveValCollisions`               | `resolveValCollisions`           |
| Sub-watermark gap reuse      | not exploited                        | `findGap` over the interval list |
| Mark-full criterion          | can't fit at watermark               | no gap anywhere fits worst-case E |

The two policies agree on what makes a schedule *valid* (the
correctness contract). They differ on how they pack — and this proposal
preserves that difference deliberately, so the empirical packing
comparison stays meaningful.

## Bug fixes carried over from `cross_worker`

Two `cross_worker` bug fixes have root causes that apply equally to
`conflict_aware`. They are folded into the design above; collected here
for review traceability.

1. **Two-footprint fit check** (commit b34d46725). A tx's worst-case
   consensus reservation (`txGasLimit = tx.Gas()`) and its installed
   scheduler footprint (`txGasUsed = EffectiveGas`) are *different*
   quantities. Conflating them in the fit check either falsely refuses a
   placement (when `txGasUsed < txGasLimit`) or — worse — schedules a
   task the executor cannot admit, because the reservation must clear
   what `perWorkerGasAdmission` reserves. `conflict_aware` advances its
   watermark by `txGasUsed` (correct), but its fit and mark-full checks
   reserve the worst-case `txGasLimit`; the oversized-singleton widening
   likewise tracks `txGasLimit` only. See step 4 and "Mark-full,
   widening, and emission". `conflict_aware`'s scalar watermark collapses
   cross_worker's *next-task overlap* invariant to a plain tail check, so
   only the worst-case-reservation half of the bug is load-bearing here.

2. **`placed` reset memory pin** (commit 48e3c638a). `p.placed =
   p.placed[:0]` keeps the backing array; its tail slots pin the emitted
   block's `Candidate`s (and through them `blockState` + receipts) until
   overwritten. Since this design holds `placed`, reset must
   `clear(p.placed)` before truncating. See "Schedule emission".

The per-key conflict-floor index from that same commit (48e3c638a) is
*not* adopted: co-location does not compute floors. `pickQueue` instead
reads the per-queue access unions, which suffice to find the busiest
conflicting queue. The `repackedChainView` overlay pruning (also in
48e3c638a) is shared builder infrastructure, not policy logic, so it needs
no design change here.

## Testing

In `tests/repack/conflict_aware_policy_test.go`:

- Existing tests must continue to pass, except the two that asserted
  W-vs-W / W-vs-R candidates *spread across workers* — under the full
  conflict triple those now funnel onto one worker, so they were rewritten
  (see below).
- Tests (in `conflict_aware_policy_test.go`):
  - **Valid schedule shape**: place a non-trivial mix of R-vs-W,
    W-vs-W, W-vs-R candidates; assert the emitted schedule satisfies
    `V(i).Pos > V(i-1).Pos`, `V(i).Pos > E(i).Pos`, no Rule 3 hazards.
  - **W-vs-W funnel**: two writers to the same slot; assert they land on
    the *same* worker and the later writer's V is past the earlier
    writer's V in packed order.
  - **W-vs-R funnel**: a reader then a writer of the same slot; assert
    same worker and writer.V > reader.V in packed order.
  - **R-vs-W same worker**: a writer then a reader; assert same worker
    and reader.E == writer.V.startGas + 2.
  - **Rule 3 cross-worker bump**: two independent txns of equal gas land
    on different workers wanting the same V slot; assert the second's V
    is bumped past its natural `eEnd + 1` floor.
  - **V-doesn't-fit deferral**: a conflicting candidate whose E fits but
    whose V runs past the limit; assert it is deferred (no placement, no
    `gasUsed` mutation, no emission while another queue is open).
  - **Two-footprint fit** (regression for b34d46725): a candidate with
    `txGasUsed < txGasLimit` whose `txGasUsed` would fit a near-full
    queue but whose worst-case `txGasLimit` would not — assert the fit
    check rejects on `txGasLimit`, and that on success the watermark
    advances by `txGasUsed`. Plus a stipend-inflated candidate
    (`txGasUsed > txGasLimit`) that fits nowhere — assert it errors.

In `tests/microbench/`:

- `repack_conflict_aware_prebuilt_test.go` mirrors
  `repack_cross_worker_prebuilt_test.go`: routes conflict_aware's
  schedule through `NewDeterministicPrebuiltExecutorFactory`, asserts
  receipts match the algorithmic deterministic executor *and*
  `core.ReportStats()` shows zero re-executions, for both a
  conflict-heavy and an all-independent workload.

## Open Questions

- **Compactness vs the busiest-conflicting queue.** Pinning a conflicting
  candidate to the *busiest* conflicting worker can pile load onto a queue
  that is busy with unrelated (non-conflicting) txns, when a less-loaded
  conflicting queue might still clear all of this candidate's conflicts at
  a lower watermark. Selecting that tighter queue safely would require
  knowing the highest conflicting V (not just which queues conflict),
  i.e. more than the unions carry. Not pursued — the busiest-conflicting
  rule is simple, decided from the unions alone, and provably correct.
