# Cross-Worker Repacking Utilization: Policy Investigation Brief

## Status

**Resolved.** See `utilization_investigation_findings.md`. Root cause: the
baseline scatters validation tasks across workers, fragmenting capacity and
capping utilization near 50% even with zero conflicts. Fix (Knob B): place each
tx's validation on its execution worker — registered as the `cross_worker`
policy (`cw_vlocalpref`). Real 67M corpus, 4 workers: 0.6588 → 0.7192
(+6.0 pp); offline sweep shows +7.6 to +16.5 pp at 4–8 workers.

## Problem

Cross-worker repacking achieves **50.4% aggregate gas utilization** on the
Avalanche C-Chain 67M–69M corpus at 4 workers, 15M per-worker gas limit. The
question is **what alternative repacking policies could lift this number**.
The investigation is design-driven, not diagnostic — we are less interested
in attributing the waste than in finding a policy that wastes less.

This is a packing-stage problem, not an executor problem. The executor
faithfully runs whatever the packing policy emits.

## Why this matters

The per-worker gas thesis underlying `\system` says: validators recover
per-node parallelism by repacking transactions into blocks under a per-worker
gas budget, and the deterministic OCC scheduler executes those blocks at
roughly worker-count× the serial throughput. Real measured speedup at
4 workers on this corpus is ~2.4× (see
`/users/squ27/avax/data/repacked/analysis/packing-characterization.csv`),
well below the 4× ceiling. A meaningful slice of that gap is packing
inefficiency — capacity allocated to a block but not filled with real
transactions. Raising aggregate utilization tightens the gap and
strengthens the §5.3 headline.

## Definition

For each emitted block:

```
effective_per_worker_limit = max(default_per_worker_limit,
                                 max over txs of (Placement.Execute.Gas + tx.Gas()))
per_block_capacity         = effective_per_worker_limit * num_workers
used_gas                   = block.Header().GasUsed       // = sum of receipts' GasUsed
utilization_per_block      = used_gas / per_block_capacity
aggregate_utilization      = sum(used_gas) / sum(per_block_capacity)
```

The `effective_per_worker_limit` widens above the default only when a single
candidate's `tx.Gas()` exceeds the per-worker budget on an empty queue
("oversized singleton" handling — see
`tests/repack/doc/done/cross_worker_conflict_policy_design.md` line 159).

The `average_packed_utilization` field in `summary.json` is **buggy**
(`summary.go` lines 62–75 use a denominator that doesn't reflect realized
capacity on most runs). Use the new `check_utilization` CLI — see *Tooling*.

## Current baseline (cross-worker-4, 67M–69M, 15M default)

| Statistic | Value |
|---|---|
| Blocks | 528 |
| Aggregate utilization | **0.5036** |
| Mean per-block utilization | 0.5041 |
| Min / median / max | 0.016 / 0.534 / 0.819 |
| p25 / p75 / p99 | 0.456 / 0.608 / 0.773 |
| Blocks widened above default | 26 (4.9%) |

The distribution is concentrated near the median; aggregate and mean agree
to four decimals, so no single block is skewing the aggregate. The best
single block reaches only 0.819 — even an optimal block under this policy
leaves ~18% unused.

## Constraints any new policy must respect

The constraints below are non-negotiable. Any proposed variant that
violates one of them is out of scope (see also *Out of scope* below).

1. **The schedule must be executor-acceptable.** All parse-time and
   runtime conditions in
   `prebuilt_schedule_deterministic_executor_design.md` must hold (one
   E and V per tx; V > E in packed order; V monotonic; Rule 3 commit
   ordering; per-worker gas budget never exceeded). The executor rejects
   any schedule where a worker would receive a transaction with
   `q.gasUsed + tx.Gas() > queueGasLimit` — i.e., reservation must use
   `tx.Gas()` (the limit), not the estimated used gas. Validate via
   `tests/microbench/repack_cross_worker_prebuilt_test.go`.
2. **Conflict floors stay.** `execFloor` (R-vs-W) and `validateFloor`
   (W-vs-W, W-vs-R) are correctness-critical. Variants may change *how*
   the policy navigates around floors, not *whether* it respects them.
3. **Determinism.** No wall-clock time, OS scheduling, randomness, or
   non-deterministic map iteration. Tie-breaks must be stable across
   replicas.
4. **Same on-chain semantics.** Transaction receipts and final state must
   match sequential execution. Candidates can be deferred to a later
   block but cannot be reordered within the candidate stream — the
   stream arrives in source-chain order and reordering would change
   receipts.

## The policy primitives

For each candidate the policy makes three decisions in sequence:

1. **Include or defer.** Should this candidate be admitted to the
   current block at all, or pushed to the pending queue for a future
   block? (Knob C)
2. **If included: pick the exec worker.** Which worker hosts E? (Knob A)
3. **Pick the validate worker.** Which worker hosts V, given E's
   placement? (Knob B)

Today (`cross_worker_conflict_policy.go`):

- **Include or defer:** include if *any* worker has room at the candidate's
  `execFloor`; defer to pending only if no worker fits. There is no
  selective deferral.
- **Pick exec worker:** rank by `(gap, startGas, workerID)` lex-ordered;
  smallest gap wins.
- **Pick validate worker:** same `(gap, startGas, workerID)` ranking
  applied to V placement after `validateFloor = max(validateFloor, eEnd + 1)`.
  V may land on a different worker than E.

The three knobs below are the directions to explore. The first (Knob C
selective deferral) is the broadest and most likely high-leverage; A and
B are narrower but cheaper to implement.

### Knob A — Exec worker selection

**Current.** Smallest `gap = startGas - q.gasUsed` after floor application;
ties broken by smaller `startGas`, then smaller `workerID`.

**Variants.**

- **A1. Best-fit by remaining capacity.** After applying the placement,
  prefer the worker that would end with the *smallest* remaining
  capacity (tightest fit). Classical bin-packing heuristic; tends to
  leave large empty workers free for large future txs.
- **A2. Worst-fit by remaining capacity.** Prefer the worker that would
  end with the *largest* remaining capacity. Spreads load; may keep
  the laggard from falling further behind, which matters for the
  "all queues full" emit trigger.
- **A3. Floor-impact-aware.** Among workers that can host this
  candidate, prefer the one whose post-placement `gasUsed` would induce
  the smallest floor lift on future candidates with overlapping
  read/write sets. Requires looking at the read/write sets of the
  candidate's predecessors in the current block; computable in O(K).
- **A4. Same-worker-as-conflicting-prior.** If the candidate has an
  R-vs-W conflict with a prior, prefer placing E on the prior's worker
  (so `execFloor` reduces to a same-worker advance, not a cross-worker
  gap). Trades cross-worker parallelism for tighter packing; expect
  mixed results.

### Knob B — Validation worker selection

**Current.** Same `(gap, startGas, workerID)` ranking applied to V
placement. V can land on any worker.

**Variants.**

- **B1. V on same worker as E (always).** Keeps each tx local. The
  `validateFloor = eEnd + 1` is already on the same worker, so this
  reduces V to a single same-worker advance with no cross-worker
  collision resolution. Pros: fewer `resolveValCollisions` bumps;
  potentially fewer cross-worker chains. Cons: ties E and V capacity
  together (a worker with a long E may push V over its limit).
- **B2. V on worker with smallest current V.gasUsed (regardless of E).**
  Pure V-side load balancing. Could reduce V-collision cascades but
  may worsen E placement for subsequent candidates.
- **B3. V on the worker that ran the previous V (if not full).** Keep
  V chains local to one worker. Validation is 1 gas per tx, so a
  V-dedicated worker fills slowly; might let other workers run E
  exclusively.

### Knob C — Selective admission (defer-when-fits)

**Current.** A candidate is deferred only when no worker can host it.
No mechanism exists for choosing to defer a candidate that *would fit*
in favor of a better packing outcome.

This is the broadest knob: any deferral criterion is allowable as long
as it is deterministic and respects the on-chain-order constraint
(candidates within the source stream cannot be reordered, but the same
candidate can be deferred and re-tried against fresh floors later).

**Variants.**

- **C1. Gap-bounded deferral.** If placement would idle more than X% of
  the chosen worker's remaining range (or more than Y absolute gas),
  defer this candidate and try the next one from the stream. The idea:
  a candidate that forces a big floor-induced gap leaves a hole that
  may not get filled; better to defer and try in the next block when
  the floor will be lower. Sweep X ∈ {0.10, 0.20, 0.30, 0.50}.
- **C2. Oversized-singleton deferral.** If `tx.Gas() > constraints.GasLimit`,
  do not widen the current block to fit it. Instead, defer until the
  current block emits and place the oversized tx in its own dedicated
  block. Variants: always-defer (C2a), defer-only-if-current-block-non-empty
  (C2b), defer-and-re-batch-with-other-oversized-singletons-in-lookahead
  (C2c, possibly multi-singleton per block on different workers).
- **C3. Lookahead-aware deferral.** Look at the next K candidates in
  the lookahead. If the current candidate would land at a non-trivial
  floor F but the next candidate would land at the worker's current
  `gasUsed` (no floor), defer the current candidate and try the next
  one first. This effectively reorders *within the lookahead* without
  changing on-chain order, because deferred candidates are re-queued
  to pending and re-tried against future floors. Sweep K ∈ {1, 4, 16}.
- **C4. Predictive worst-case deferral.** If placing this candidate
  would push the laggard worker further behind (because placement
  triggers a downstream `markFullForCandidate` cascade on the
  non-chosen workers), defer. Keep workers balanced to delay the
  all-queues-full emit trigger.

C1, C2, C3 are local and cheap to implement; C4 is more ambitious and
should follow once the simpler variants are measured.

**A note on deferral cost.** Deferred candidates re-enter the pending
queue. They will be re-tried against fresh floors when the next batch
is processed. The throughput cost is non-trivial: each deferred
candidate is re-evaluated O(blocks-until-placement) times. The
investigation should report (a) the deferral rate per variant and (b)
the corpus-wide candidate-evaluation count, to make sure aggressive
deferral doesn't blow up packing latency.

## Suggested investigation order

1. **C1.** Gap-bounded deferral is the smallest implementation lift in
   Knob C and directly targets the floor-induced idle gas that
   dominates per-block waste. Sweep the threshold.
2. **A1, A2, B1.** Bin-packing fundamentals; each is a small change to
   the `choose*Worker` ranking. Run as a small matrix of
   {A-current, A1, A2} × {B-current, B1} and compare.
3. **C2.** Oversized-singleton deferral. 5% of blocks at baseline are
   widened. Each widened block currently wastes 3 of 4 workers'
   extended capacity. Deferring these to dedicated singleton blocks
   may cost per-tx latency but should raise per-block utilization on
   the remaining 95%.
4. **C3.** Lookahead-aware deferral. Larger implementation lift than
   C1/C2; results from C1 should inform whether this is worth pursuing.
5. **A3, A4, B2, B3.** Floor-impact and load-balancing refinements.
6. **C4.** Predictive worst-case deferral. Last because it requires the
   most code and its expected gain depends on the laggard-imbalance
   pattern, which the earlier measurements will reveal.

## Evaluation methodology

For each variant:

1. Implement as a new policy in `tests/repack/` (do not modify
   `cross_worker_conflict_policy.go`; add a sibling, e.g.,
   `cross_worker_c1_policy.go`). Register the policy name in
   `tests/repack/pack/main.go`.
2. Re-run the repack pipeline on Avax C-Chain 67M–69M at 4 workers,
   15M default, producing a destination leveldb at
   `/users/squ27/avax/repack-<variant>-4/`.
3. Run `check_utilization` against the new leveldb; record aggregate
   utilization, mean per-block utilization, distribution (min, p25,
   median, p75, p99, max), block count, blocks-widened count.
4. Run `tests/microbench/repack_cross_worker_prebuilt_test.go` on a
   sample of the new blocks to confirm the executor accepts the
   schedule.
5. Record packing-stage cost: total candidate-evaluation count
   (a proxy for deferral thrash), wall time of the pack stage.
6. Compare against the baseline (50.36%) in a single summary table.

A variant that raises aggregate utilization by ≥ 5 percentage points
without ≥ 2× packing-stage slowdown and without schedule-rejection
warrants a write-up.

## Out of scope

- **Reserve-by-used-gas.** The executor's per-worker budget check uses
  `tx.Gas()` (the limit); reserving less would cause schedule
  rejection. Changing the executor's admission rule is a separate
  design problem.
- **Reordering the candidate stream.** Candidates arrive in source-chain
  order; reordering would change receipts. Deferral (re-queuing the
  same candidate to be re-tried later) is allowed because it does not
  change the on-chain order in any observable way.
- **Lookahead sweep.** `LookaheadBatches: 1000` is set deliberately to
  keep memory footprint small. Do not change it.
- **Early block emission.** Emitting before queues are full produces
  more blocks with less filling per block; under the aggregate-utilization
  metric (`sum(used_gas) / sum(capacity)`), this trades waste in one
  block for the same waste split across more blocks. Not a utilization
  lever.
- **Per-worker asymmetric limits** (would let an oversized singleton
  widen one worker without inflating the others). Requires the
  executor to accept per-worker `queueGasLimit`, currently a per-block
  constant — design change outside this investigation.
- **Executor correctness invariants**
  (`prebuilt_schedule_deterministic_executor_design.md`).
- **Conflict-floor removal** — `execFloor` and `validateFloor` are
  correctness-critical.
- **Determinism breakage.**
- **Multi-dimensional gas** (paper future work).
- **Compiler / EVM changes.**

## Tooling

### Measure utilization

```
cd /users/squ27/avax/Avax-pEVM && \
  go run ./tests/repack/check_utilization/ \
    -db /users/squ27/avax/repack-<variant>-4 \
    -out /tmp/check_util.csv
```

CSV columns: `height, num_txns, used_gas, effective_per_worker_limit,
per_block_capacity, utilization, effective_per_worker_limit_source`.
Source: `tests/repack/check_utilization/main.go`.

### Inspect a single block

```
cd /users/squ27/avax/Avax-pEVM && \
  go run ./tests/repack/dump_block/ \
    -db /users/squ27/avax/repack-<variant>-4 \
    -height <height>
```

### Re-run the repack pipeline

Repack data is produced from a coreth source DB. The current baseline
dataset at `/users/squ27/avax/repack-cross-worker-4/` was generated at
4 workers, `constraints.GasLimit = 15M`, `LookaheadBatches: 1000` on
Avax C-Chain blocks 67M–69M. CLI: `tests/repack/pack/main.go`. The
`Constraints` struct in `tests/repack/policy.go`.

### Schedule format

Block + schedule colocated in the destination leveldb under keys
`BlockKey(height)` (8 raw bytes, big-endian) and `ScheduleKey(height)`
(`"sch/"` + 8 bytes). Decoding via `reexecute.DecodeSchedule(bytes)`
returns `*blockexecutor.Schedule`. Each `Schedule.Txs[i]` is a
`TxPlacement{Execute: TaskSlot{Gas, WorkerID}, Validate: TaskSlot{Gas,
WorkerID}}`. See `Avax-pEVM/tests/reexecute/schedule.go` and
`Avax-pEVM/graft/coreth/core/parallel/blockexecutor/prebuilt_schedule_executor.go`
lines 30–52.

## Pointers

- **Policy implementation:** `Avax-pEVM/tests/repack/cross_worker_conflict_policy.go`
- **Policy design (read this first):** `Avax-pEVM/tests/repack/doc/done/cross_worker_conflict_policy_design.md`
- **Other policies for reference:** `Avax-pEVM/tests/repack/sequential_fill_policy.go`,
  `Avax-pEVM/tests/repack/conflict_aware_policy.go`
- **Builder (block construction):** `Avax-pEVM/tests/repack/builder.go`
- **Summary builder (buggy formula, for reference):** `Avax-pEVM/tests/repack/summary.go` lines 50–87
- **Constraints / parameters:** `Avax-pEVM/tests/repack/policy.go` (`Constraints` struct)
- **End-to-end tests:** `Avax-pEVM/tests/microbench/repack_cross_worker_prebuilt_test.go`
- **Current dataset:** `/users/squ27/avax/repack-cross-worker-4/`
- **Analysis script (paper-side, for context):** `Avax-pEVM/scripts/analysis/reexec_repack_analysis.py`

## Acceptance for the investigation

The investigation is done when the delegate produces a write-up that:

1. Implements at least the Knob C (C1, C2) and Knob A/B variants from
   the priority list, with measured aggregate utilization on the
   corpus.
2. Recommends one or more variants with concrete utilization-gain
   estimates and identified trade-offs (deferral rate, packing-stage
   slowdown, latency / fairness implications).
3. Sanity-checks each proposed variant against
   `repack_cross_worker_prebuilt_test.go` to confirm the schedule
   remains executor-accepted.
4. Reports any variant that *worsens* utilization, with a short
   explanation of why (so the result is informative either way).
