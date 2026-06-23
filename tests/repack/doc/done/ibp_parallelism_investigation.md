# Why cw_fill21k Builds "Less Parallelizable" Blocks: Investigation

Status: **done** — measured on the 67M corpus (offline replay of a captured
candidate stream + the full-run `ibp.csv`), root cause identified, the two
proposed design choices prototyped and measured, recommendations below.

## The question

`cw_fill21k` is the densest, most "conflict-aware" config we have, yet on the
67,000,001–69,000,000 corpus it reports **lower average IBP than plain
`sequential_fill`**, and per-block IBP drifts down over a run. Bug, or is the
greedy policy actually bad?

## TL;DR

1. **Not a bug.** The IBP numbers are computed correctly and consistently.
2. **`cw_fill21k` is a genuinely *suboptimal config*, dominated by `cross_worker`
   at every worker count** on *both* IBP and utilization. Its emit-probe +
   conflict-taint cascade **under-fills** blocks (util 0.32–0.75 vs
   `cross_worker` 0.44–0.78), and under-filled blocks have fewer txs → lower IBP.
   The low IBP is a *symptom of under-filling*, not of bad parallelization.
3. **IBP is the wrong yardstick for this question.** IBP = txCount / longest-RAW-
   chain is a property of the *grouping* only; it ignores worker placement *and*
   the WAW/WAR commit floors the executor enforces. `sequential_fill` has the
   **highest IBP of any policy and a parallel speedup of exactly 1.0** (it emits a
   single-lane schedule). The metric that matters is **achieved cores-busy =
   util × W = parallel speedup**.
4. On achieved speedup, the cross-worker policies do ~3–4×; the **workload's RAW
   parallelism ceiling is only ~8.5× and cores-busy saturates by W≈4–5.** W=8 is
   past the point of diminishing returns for this corpus.
5. **Both proposed design choices were prototyped and both *hurt or no-op*.**
   Min-gap exec + V-local are already near-optimal for the placement sub-problem.
   The remaining loss is *floor-induced idle*, which is structural to streaming
   under this corpus's write-contention, not a placement mistake.
6. "IBP decreases over a run" is a **workload property** — it shows up identically
   in `sequential_fill`, so it is not policy-induced.
7. **The biggest single win — commutative balance deltas (§7).** Every tx
   increments the coinbase reward balance, which the conflict model counted as an
   all-pairs WAW and which therefore serialized every block's commit order. But a
   `BalanceWriteDelta` *commutes* (the MVCC store accumulates deltas), so that WAW
   is spurious. Making the policies delta-aware lifts `cross_worker` to **+22%
   speedup / +10pp util at W8** and turns `conflict_aware` from broken (0.12 util)
   into competitive (0.46), and raises the executor parallelism ceiling from a
   bogus 1.0 to **6.87×**. This is now implemented (§7).

## 1. The data (full 67M run, `exec-data/repacked/*/ibp.csv` + `summary.json`)

Dir suffix `-N` scales the single-worker `sequential_fill` block to `N×20M` gas
so it matches the total capacity of the `N`-worker `cw_fill21k` block.

| N | seq avg_IBP | cw_fill21k avg_IBP | seq util | cw_fill21k util | cw blocks | seq blocks |
|---|---|---|---|---|---|---|
| 2 | 30.7 | 29.0 | 0.90 | 0.71 | 133,235 | 104,598 |
| 4 | 33.5 | 30.5 | 0.94 | 0.55 |  85,079 |  50,495 |
| 8 | 35.5 | 30.5 | 0.93* | 0.34 |  68,782 |  25,390 |

`cw_fill21k` makes **more, emptier** blocks (util collapses with W) and so each
block holds fewer txs and shows lower IBP. (*the seq-8 util denominator is
mis-scaled in that run; IBP is unaffected.)

This collapse is the *known* `cw_fill21k`/ProbeTaintConflict behavior
(`utilization_investigation_findings.md`): on hot contracts the first deferred
candidate taints its whole conflict chain, so the block starves and emits
under-filled. We are seeing its IBP consequence.

## 2. IBP is grouping-only; the right metric is achieved speedup

IBP/`LongestChain` is derived from RAW edges among the txs *placed in a block*,
independent of which worker runs what. So:

- It cannot be moved by the worker-placement design choices (they change the
  *schedule*, not the grouping).
- `sequential_fill` scores **highest** IBP (35) yet emits a **single-lane**
  schedule (speedup 1.0) — its blocks are "parallelizable in principle" but the
  policy never produces a parallel schedule for them.

Offline replay decomposing each emitted block (`tests/repack/ibp_explore`,
15k-block capture, G=20M):

| policy | W | util | avg speedup (cores busy) | fill | balance |
|---|---|---|---|---|---|
| sequential_fill | 4 | 0.94 | **1.00** | – | – |
| cw_fill21k | 4 | 0.56 | 2.67 | 0.84 | 0.97 |
| cross_worker | 4 | **0.72** | **3.02** | 0.94 | 0.99 |
| cw_fillsender | 4 | **0.82** | **3.31** | 1.00 | 1.00 |
| cw_fill21k | 8 | 0.32 | 3.07 | 0.84 | 0.95 |
| cross_worker | 8 | 0.44 | 3.62 | 0.98 | 0.98 |
| cw_fillsender | 8 | 0.49 | 3.94 | 1.00 | 0.99 |

Read this as: **`cross_worker` and `cw_fillsender` dominate `cw_fill21k` on every
axis.** `sequential_fill`'s headline util is a single core at 94%, i.e. ~1 core
of throughput; the cross-worker policies deliver ~3–4 cores of throughput.

`fill` (fullest worker / limit) and `balance` (mean / max worker load) are both
~0.95–1.0 — so the workers are **full and evenly loaded in *span* terms**, yet
util is ~0.5. The missing ~50% of every worker's span is **idle gas** wedged
under conflict floors, not load imbalance.

## 3. The parallelism ceiling (`tests/repack/critpath`)

Critical-path analysis over the whole 205k-tx captured stream:

- **RAW-only gas-IBP = 8.54** (longest gas dependency chain = 11.7% of total
  gas). This is the true data-parallelism ceiling.
- **RAW+WAW+WAR gas-IBP = 1.00** — because **one key is written by 100% of
  transactions** (the fee/blackhole recipient). That key is only *written*, never
  read, so it serializes the cheap *commit* lane (~2 gas/tx) but **not
  execution**. So the executor-relevant ceiling is the RAW 8.54, not 1.0.

Therefore: ideal cores-busy ≤ min(W, 8.54). At W=4 the ceiling is 4.0; achieved
is ~3.0–3.3. At W=8 the ceiling is 8.0; achieved is ~3.6–3.9. **The workload
allows ~8.5× but streaming + block boundaries + per-block WAW/WAR floors cap the
achievable at ~4×, and cores-busy saturates by W≈4–5.** W=8 buys almost nothing.

## 4. The two proposed design choices — prototyped and measured

Both were implemented as knobs on `CrossWorkerTunablePolicy` (new
`ExecStrategy`/`ValStrategy` values, registered as `cw_exec_ll`,
`cw_exec_lltie`, `cw_val_early`, `cw_val_localearly`). 15k capture, vs the
`cross_worker` baseline:

| policy | W4 util | W4 speedup | W8 util | note |
|---|---|---|---|---|
| cross_worker (baseline) | **0.718** | **3.02** | **0.443** | min-gap exec + V-local |
| cw_exec_ll (spread, load-primary) | 0.617 | 2.63 | 0.370 | **worse** |
| cw_exec_lltie (min-gap, load tiebreak) | 0.630 | 2.67 | 0.384 | **worse** |
| cw_val_early (earliest V globally) | 0.595 | 2.43 | 0.309 | **worse**, balance→0.62 |
| cw_val_localearly (local, else earliest) | 0.718 | 3.02 | 0.443 | **no-op** |

**Design choice 2 (exec placement).** The premise is that min-gap "eagerly piles
non-conflicting txns onto one worker." It does not: min-gap breaks gap ties by
*lowest startGas*, which already routes independent txns to the emptiest worker
(balance is 0.99). Making load-balance the primary key (`cw_exec_ll`) is strictly
worse, because it forces a *conflicting* candidate (high execFloor) onto an empty
worker, idling everything below the floor. Min-gap's whole point is to put
conflicting work where a worker has already climbed to the floor (least idle) and
to backfill sub-floor gaps; replacing it loses that.

**Design choice 1 (validation placement).** In the scheduler-gas model a
validation task is 1 gas, and V-local already places it at the lowest feasible
position (`E.end+1`), so it is already near the earliest commit. Forcing V to the
globally-earliest slot (`cw_val_early`) re-introduces exactly the cross-worker
fragmentation the original Knob-B fix removed (balance collapses 0.99→0.62 at
W8). Keeping V local but spilling to *earliest* instead of *min-gap* on overflow
(`cw_val_localearly`) is a no-op here — local V essentially always fits.
*Caveat:* the offline model charges validation 1 gas; if the **real** executor's
validation cost (re-reading the read set) is significant, design choice 1 could
matter for wall-clock makespan in a way this model cannot see. That is the one
open thread worth a real-executor measurement.

## 5. Where the recoverable win actually is

The only lever that moved util was **reordering to backfill floor-induced gaps**:
`cw_fillsender` (V-local + emit-probe + sender-only taint) reaches **0.82 @W4 /
0.49 @W8**, the best of any policy, by pulling later independent work into the
idle gaps. The strict-order version (`cw_fill21k`) cannot do this on hot
contracts — the conflict taint cascades — which is exactly why it under-fills.
So under the corpus's write-contention, the recoverable utilization lives in
**admission/reordering, not worker selection**, and it requires relaxing strict
source-order to per-sender order (which the pipeline already does).

## 7. Commutative balance deltas — the real lever (implemented)

The critical finding came from the ceiling tool: one key is **written by 100% of
txs** (the coinbase / blackhole reward path) and **read by none**, which made the
RAW+WAW+WAR critical path the entire stream (gas-IBP 1.0). That reward write is a
`BalanceWriteDelta` (`parallel.BalanceWrite{Kind: BalanceWriteDelta}`), and the
MVCC store accumulates deltas commutatively (`mergeBalanceWrites` /
`resolveBalanceWrite`). So **two txs that only *increment* the same balance do not
actually WAW-conflict** — the order of their commits does not change the result.
The packing conflict model, however, treated every write as order-sensitive, so it
charged an all-pairs WAW on the coinbase and serialized every block's commit order.

### The fix

`accessSetsFromWriteSet` now splits a tx's writes into non-commutative writes
(`WriteSet`: absolute balance sets, nonce, code, storage, lifecycle) and
commutative balance-delta writes (`CommWriteSet`). The conflict-aware policies gate
asymmetrically:

| candidate access to key k | conflicts with prior … |
|---|---|
| read k | any write of k (absolute or delta) — RAW |
| absolute write k | any write of k, and reads of k |
| **delta write k** | **absolute writes and reads of k — but NOT prior deltas** |

So the coinbase (delta-only, never read) induces **no** floor at all, while a
balance that is genuinely read still gets its RAW/WAR edges (verified by
`TestCommutativeDeltaStillConflictsWithReader`). The deterministic executor already
commits deltas commutatively, so the relaxed schedules stay correct — the full
prebuilt-executor test still reports zero re-executions.

### Measured impact (offline replay, exact for the write-only coinbase key)

| W=8 | util | speedup | W=4 | util | speedup |
|---|---|---|---|---|---|
| cross_worker (before) | 0.443 | 3.62 | | 0.718 | 3.02 |
| **cross_worker (delta-aware)** | **0.546** | **4.40** | | **0.768** | **3.40** |
| conflict_aware (before) | 0.125 | 1.0* | | 0.249 | 1.0* |
| **conflict_aware (delta-aware)** | **0.456** | **3.67** | | **0.749** | **3.06** |

(*conflict_aware was funnelling every tx onto one queue because the coinbase WAW
made every candidate "conflict" with every queue.) Dropping the coinbase key alone
(write-coverage ≥ 0.99) accounts for the entire gain — the other ~1860 write-only
keys contribute nothing. The executor parallelism ceiling rises from gas-IBP 1.0 to
**6.87** (RAW-only is 8.54), so `cross_worker`'s 4.40 at W8 now sits against a real
6.87 ceiling rather than a bogus 1.0.

### Files

`executor.go` (write-set split), `model.go` (`TxMetadata.CommWriteSet`),
`capture.go` (`CommWriteKeys`), `offline_replay.go` (reconstruct), and the
conflict gating in `cross_worker_conflict_policy.go`,
`cross_worker_tunable_policy.go`, `conflict_aware_policy.go`. Regression:
`commutative_delta_test.go`.

## 8. Heuristic re-sweep under the delta-aware model — load-balancing flips to a big win

Removing the coinbase WAW (§7) changed the conflict landscape enough that the
placement heuristics had to be re-measured. Round 1 (§4, before the delta fix)
found every knob *hurt*. Round 2 (delta-aware, on the `cap8k_delta` capture)
finds the opposite for execution placement:

**Exec placement (all with V-local-preferred), aggregate achieved speedup:**

| W | cross_worker (ExecMinGap) | **cw_exec_ll (ExecLeastLoaded)** | ceiling (aggIBPg) |
|---|---|---|---|
| 4 | 3.54 | **3.72** | ~7.3 |
| 6 | 4.54 | **5.22** | ~8.0 |
| 8 | 4.91 | **6.39** | ~8.3 |
| 12 | 5.10 | **7.60** | ~8.7 |
| 16 | 5.29 | **7.99** (91% of ceiling) | ~8.8 |

`ExecMinGap` plateaus at ~5×; **`ExecLeastLoaded` scales to ~8×, the workload's
RAW gas-parallelism ceiling.** The mechanism is in the forced-emission split: at
W=8 load-balancing drops forced (under-filled) blocks from **40.8% to 8.6%** —
spreading work evenly lets every worker fill, so blocks complete naturally
instead of being flushed under-filled at the lookahead boundary.

**Causal proof (same capture, `-fold-commutative` toggles only the coinbase
treatment), W=8:**

| | cross_worker | cw_exec_ll |
|---|---|---|
| folded (coinbase = conflict, old) | 3.92 | **3.25** (loses) |
| delta-aware (new) | 4.91 | **6.39** (wins) |

So `ExecLeastLoaded` is counter-productive *with* the spurious coinbase WAW (it
spreads conflicting txns onto empty workers, idling them below the forced floor)
and a large win *without* it. The two changes compound: delta-aware conflicts +
load-balanced exec roughly **double** achievable parallelism (~4× → ~8×) versus
the original `cross_worker`.

**Validation placement.** `ValEarliest` helps at W=8 *only* paired with
`ExecMinGap` (5.05 vs 4.91); paired with `ExecLeastLoaded` it *hurts*
(`cw_ll_early` 5.93 < `cw_exec_ll` 6.39) — load-balancing already balances, and
global-earliest V breaks V-locality. `cw_bestfit` consolidates and craters at
high W (forced 66% @W8); `cw_worstfit`/`cw_lltie` ≈ baseline.

**Winner: `cw_exec_ll` = ExecLeastLoaded + ValSameWorkerPreferred.** Flat util
~0.74–0.78 through W=8 and speedup tracking the ceiling. Measured on
`cap8k_delta` (8k blocks / 110k txs); large and monotone across W=2–16 with a
clean mechanism, but worth confirming on a larger delta-tagged capture before
production. The residual gap to the ceiling is genuine hot-storage RAW
contention, only reachable by reordering (relaxed semantics).

## Recommendations

1. **Stop using `cw_fill21k` as the strict baseline.** `cross_worker`
   (`cw_vlocalpref`) already beats it on IBP *and* util *and* speedup, for free,
   with no semantics change.
2. **Use W≈4 (maybe 5).** Cores-busy saturates ~3.0–3.9; W=8 wastes >half the
   capacity for ~+0.3 cores. Right-size workers to the workload's ~8.5× RAW
   ceiling, not above it.
3. **If per-sender-order divergence is acceptable (it already is in this
   pipeline), use `cw_fillsender`** — ~0.82 util / ~3.3 cores at W4, the genuine
   improvement, driven by gap-backfilling reorder.
4. **Do not pursue the two worker-placement heuristics** as throughput levers —
   measured negative; min-gap + V-local are near-optimal for placement.
5. The remaining gap to the 8.5× RAW ceiling is **write-contention on hot
   contracts** (intrinsic to the workload). Material further gains need either an
   application-level reduction in hot-key write contention, or a renaming/MVCC
   executor that does not serialize WAW on the universal fee key — not a packer
   change.

## Tooling added (all additive, existing tests green)

- `tests/repack/offline_metrics.go` — `ReplayCaptureBlockMetrics`: per-emitted-
  block IBP, achieved speedup, fill, balance under offline replay.
- `tests/repack/ibp_explore/` — sweeps policy × W × G over a capture, reports the
  grouping-vs-scheduling decomposition and the IBP-over-index trend.
- `tests/repack/critpath/` — the workload parallelism ceiling: global RAW and
  RAW+WAW+WAR gas critical path, per-key coverage (surfaced the universal fee
  key), and the min(W, gasIBP) cores-busy ceiling.
- `CrossWorkerTunablePolicy` gained `ExecLeastLoaded`, `ExecMinGapLoadTie`,
  `ValEarliest`, `ValLocalElseEarliest` and the matching `cw_exec_*`/`cw_val_*`
  registry configs, so the design choices remain reproducible.
