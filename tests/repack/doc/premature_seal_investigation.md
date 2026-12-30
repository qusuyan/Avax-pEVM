# Cross-Worker Premature Seal / Low Utilization at High Worker Counts

Status: **done.** The outcome is lazy lane opening, kept in the code as
`cw_lazyopen75` (§4b). Every other configuration named below (`cross_worker`,
`cw_baseline`, `cw_exec_ll`, `cw_ll_early`, `cw_val_early`, `cw_fill*`,
`cw_bestfit`, `cw_worstfit`, `cw_lazyopen`, `cw_lazyopen80`) and the
`conflict_aware` policy were exploration configurations that have since been
removed; they appear here only as the measurements that led to
`cw_lazyopen75`.

## The question

`cross_worker` (min-gap execution placement, validation kept on the execution
worker when it fits; the recommended configuration at the time) emits many
low-utilization blocks, especially at W=12/16 (full-run
`average_packed_utilization` 0.34 / 0.26 on blocks 67,000,001–69,000,000).
Under what conditions does the policy mark a block full? Is one large
transaction sealing the block? Did the other configurations registered at the
time do better?

## TL;DR

1. **The seal trigger is always a large-gas-limit transaction** (`nofit-exec`).
   At W=12 the median sealing candidate carries an **18.6M gas limit** (p10 8M);
   at W=2 the median is 3.5M. `findGap` admits against the *worst-case
   reservation* `start + tx.Gas() ≤ 20M`, and the stream's limits are inflated
   **2.81×** over actual usage, so "does not fit" is governed by declared
   limits, not by real gas.
2. **But at high W the wasted space is not where the sealer looks.** At W=2 the
   waste is a ~20% top slab (the classic "big tx doesn't fit on top, seal").
   At W=12/16 natural blocks seal with frontiers ≈ at the 20M top (top-free
   ≈ 0.2% of capacity) while **46% of capacity is interior holes** — gaps below
   the frontiers created by conflict-floor placement that the remaining stream
   can never backfill.
3. **More than half the blocks at W=12/16 aren't sealed by the policy at all** —
   they are lookahead-boundary force-drains of a deferred-tx balloon: 56% / 67%
   of all blocks in the full runs (util 0.17 / 0.14), in runs of median 8,
   up to 126 consecutive forced blocks per boundary. Deferral is exclusively
   floor-driven (`execFloor` above any feasible slot): pending grows to 3.4k txs
   (W=12) / 5.4k (W=16) mid-window in the 1000-block probe.
4. **Marking is one-shot for independent candidates.** A candidate with
   `execFloor == 0` that fits nowhere marks *every* queue full in the same
   `handleNoFit` pass — one large tx seals the block single-handedly.
   Sticky marks from earlier no-fit candidates contribute the balance
   (mean 3.4/12 queues already marked when the sealer arrives).
5. **Ranking of the configurations registered at the time, at W=12/16**
   (offline replay of the captured 1k window; util, higher is better):

   | policy | W=12 | W=16 | pending mean | note |
   |---|---|---|---|---|
   | `cw_exec_ll` | **0.571** | **0.489** | 69 / 399 | least-loaded exec primary |
   | `cw_ll_early` | 0.537 | 0.489 | 189 / 429 | + earliest V |
   | `cw_fillsender` | 0.435 | 0.326 | 4977 / 6050 | probe + sender taint |
   | `cross_worker` | 0.397 | 0.311 | 956 / 3280 | recommended at the time |
   | `cw_val_early` | 0.397 | 0.311 | 861 / 3045 | V placement is not the lever here |
   | `cw_baseline` | 0.365 | 0.285 | 4275 / 5503 | V-scatter compounds |
   | `conflict_aware` | 0.365 | 0.298 | 999 / 1568 | watermark queues, no backfill |
   | `cw_fill21k` / `cw_fill500k` | 0.326 | 0.228 | 6286 / 7039 | probe fixes seals, drowns in pending |
   | `sequential_fill` (1 lane × W·20M) | 0.913 | 0.979 | 0 | serial schedule (speedup 1) |

   `cw_exec_ll` — a knob shelved by the earlier IBP investigation because it
   was a no-op at W≤8 — was the **strongest configuration then registered at
   W=12/16** (+17pp / +18pp over `cross_worker`), because the failure mode
   changes at high W (see §4).

## 1. The seal condition, precisely

For each candidate, `chooseExecWorker` needs a worker with a feasible slot:

- interior gaps only need width ≥ `txGasUsed` (scheduler gas), but
- every position must satisfy `startGas + tx.Gas() ≤ queueGasLimit` — the
  worst-case reservation against the *declared* limit, and
- `startGas ≥ execFloor` (RAW floor: latest writer's V position + 2).

On no-fit, `markFullForCandidate` marks every queue on which the candidate fits
*nowhere at any position ≥ 0* (queues whose content is entirely below the
candidate's floor are skipped). The block seals when all W queues are marked.
Consequences, verified by instrumentation (`sealprobe`, see §5):

- An **independent** no-fit candidate (`execFloor == 0`) marks all queues at
  once → immediate seal. Every observed seal was reason `nofit-exec`.
- A **floor-conflicted** no-fit candidate marks only queues it genuinely
  cannot fit; the rest stay open → it **defers to pending without sealing**.
  100% of deferral events are this shape. Deferral also blocks all later
  txs from the same sender (nonce order), amplifying the balloon.

## 2. Input statistics that arm the trigger (blocks 67,000,001–67,001,000)

19,130 txs; limit/used = 2.81×; gasLimit p50 = 104k, p90 = 1.46M, p99 = 4.65M,
max = 19.84M. Txs with limit > 2M are 3.5% of the stream — at W=12 a natural
block admits ~1.3–2.3k txs, so tens of multi-M-limit candidates arrive during
every block's life. There is **no** tx above the 20M per-worker budget in this
window (so oversized widening is a non-factor here).

## 3. Where the capacity actually goes (sealprobe, cross_worker)

Decomposition of natural-block capacity (capture replay; `sched` = placed gas,
`interior` = Σ maxEnd − sched, `top` = capacity − Σ maxEnd):

| W | natural blocks | filled | interior holes | top free |
|---|---|---|---|---|
| 2 | 68 | 80.1% | 0.2% | 19.7% |
| 4 | 34 | 79.9% | 4.3% | 15.8% |
| 8 | 17 | 68.8% | 27.0% | 4.2% |
| 12 | 14 | 53.7% | **46.0%** | 0.3% |
| 16 | 8 | 53.6% | **46.2%** | 0.2% |

Forced blocks add waste on both axes (W=12: 18% filled, 39% holes, 43% top).

## 4. Why higher W makes everything worse

Three mechanisms, all functions of block lifetime (a W-worker block holds
W×20M gas, so at W=12 a block stays open ~70 source blocks vs ~15 at W=2):

1. **Conflict floors are per-block state.** RAW chains climb ~txGas per hop and
   reset only when a block seals. Longer-lived blocks let hot-key chains reach
   the 20M ceiling mid-block; every subsequent conflicted tx defers
   (`nofit-exec`), and with min-gap placement the chain *consolidates on one
   worker* (a worker whose frontier is already above the floor offers gap 0;
   workers below the floor offer gap > 0), so a chain gets ≈ one lane of
   capacity per block regardless of W.
2. **Floor placements punch holes.** A conflicted tx placed at its floor on a
   worker whose frontier is below it leaves an idle gap. Early in a block the
   independent stream backfills those holes; late in a block the remaining
   candidates are mostly conflicted (their floors are above the holes) or
   large (their worst-case reservation doesn't fit the hole), so holes freeze.
   At W=12 these frozen holes are 46% of natural-block capacity.
3. **The pending balloon and its boundary dump.** Deferred txs retry only when
   a block emits (floors reset). The chain-drain rate is ~one lane per block
   while the deferral inflow scales with block size, so pending grows
   sawtooth-fashion to thousands of txs and is force-drained at each
   1000-batch lookahead boundary into runs of ~14%-util blocks (median run 8,
   max 126). These are 56% / 67% of all emitted blocks at W=12 / 16.

`cw_exec_ll` beats `cross_worker` by attacking (1): least-loaded-first
placement spreads chain hops across workers and keeps frontiers rising
together, which seals blocks *earlier* (median sealer limit drops from 18.6M
to 3.1M) but resets floors ~4× as often — pending collapses from ~956 to ~69
mean, forced blocks from 9 to 3, and util rises 0.397 → 0.571. The emit-probe
configs (`cw_fill*`) attack the sealer trigger instead and push natural blocks
to 0.99 util, but the taint cascade turns nearly the whole stream into pending
(mean > 6k) and the boundary drains give the capacity back (net worse than
doing nothing; `cw_fillsender` is the only probe variant that nets positive).

## 4b. Post-investigation experiments: `cw_bestfit`, `cw_worstfit`, `cw_lazyopen`

Three follow-ups measured on the same capture (all keeping validation on the
execution worker when it fits):

- **`cw_worstfit` is placement-identical to `cross_worker` on this stream** —
  same blocks, same seals, same pending. Its (gap, endAfter) ranking collapses
  to min-gap's (gap, startGas) for frontier appends.
- **`cw_bestfit`** (consolidate; keep lanes empty for large candidates) proves
  the reserve idea works for the *trigger*: only the 19.84M monster can seal it
  and natural util rises to 0.68 — but blocks that almost never seal never
  reset conflict floors, pending balloons to 5.7k mean, 77% of blocks become
  forced drains, and overall util drops to 0.351 (W=12), below `cross_worker`.
- **`cw_lazyopen`** (fully lazy; since removed): place on an already-opened
  lane when one fits (earliest feasible start), open the next empty lane only
  on a no-fit — so still-empty lanes remain reserved for large singletons,
  while opened lanes pack densely. Results:

  | W | `cross_worker` | `cw_exec_ll` | `cw_lazyopen` |
  |---|---|---|---|
  | 2 | 0.794 | 0.806 | **0.898** |
  | 4 | 0.783 | 0.830 | 0.830 |
  | 8 | 0.548 | **0.721** | 0.571 |
  | 12 | 0.397 | 0.571 | 0.571 |
  | 16 | 0.311 | **0.489** | 0.403 |

  Its natural blocks are the densest in the family (W=12: 78.5% filled, mean
  util 0.783; occupancy shows a clean opening gradient — lane 0 solid, later
  lanes progressively airier, no caverns). The cost is `cw_bestfit`'s disease
  in milder form: seals become rare (8 natural per window at W=12), floors
  reset rarely, pending means 3.9k/4.1k at W=12/16, and once every lane has
  been opened the giant-tx instant seal returns for the remainder of the block
  (two of the eight W=12 natural seals were 19.6M/19.8M giants at util
  0.70/0.62). Net: ties `cw_exec_ll` at W=12 via the opposite mechanism
  (dense naturals + big balloon vs airy naturals + no balloon), wins at W≤4,
  loses at W=8/16.

  The two mechanisms are complementary and pull block lifetime in opposite
  directions, which frames the solution space: keep the reserve (fixes
  large-tx fit and natural density) while restoring frequent floor resets /
  chain drain (what `cw_exec_ll` gets by sealing early).

- **`cw_lazyopen75`** (the configuration kept in the code) resolves that
  tension by warm-starting the lazy opening: ceil(3W/4) lanes are open from
  the first transaction, only the remaining quarter is reserved (at W=2
  nothing is reserved). Warm lanes fill in parallel and saturate quickly, so
  blocks seal often (floors reset, chains drain, pending stays bounded at
  278/541 mean at W=12/16), while the reserve quarter still absorbs the large
  singletons that used to seal blocks young. Overall util: 0.794 / 0.884 /
  0.856 / 0.703 / 0.527 at W=2/4/8/12/16 — the best measured multi-lane
  numbers at every W ≥ 4. Voluntary-only util is 0.90 / 0.89 / 0.89 / 0.92 at
  W=4/8/12/16 with interior holes collapsed to ~5–10% and 94.5% tx coverage at
  W=12 (80.8% at W=16, where only 5 natural blocks emit per window — the
  balloon starts creeping back). Sealers are now mid-size floor-constrained
  txs (p50 ≈ 3M, 89–100% with execFloor > 0): blocks seal because they are
  genuinely saturated. Note at W=2 the fully lazy variant (reserving 1 of 2
  lanes) measured better (0.898 vs 0.794).

- **10k-corpus validation (blocks 67,000,001–67,010,000; capture
  `capture-67M-10k.gob`, 136,115 txs)** — `cw_lazyopen75` vs `cw_lazyopen80`
  (a ceil(4W/5) warm start, since removed) at lookahead 1000 / 10000.
  `cw_lazyopen75` wins or ties everywhere: W=4 +13.7pp / +13.9pp overall (the
  single reserve lane matters enormously), W=8 +1.8pp / +4.6pp, W=12/16
  identical overall with slightly denser naturals. The 1k-window W=16
  advantage of the 4/5 variant did not replicate (it was small-sample noise).
  Note the overall mean util is determined by block count alone when the whole
  stream is packed (mean util = totalGas / (n·capacity)), so ties mean "same
  number of blocks", and the natural/forced split is the discriminating
  metric. Lookahead 10000 (no mid-stream force-drain) raises overall util and
  coverage at every W (W=12: 0.627 → 0.726 overall, 88.5% → 95.8% coverage)
  but lets the in-flight backlog grow large (pending mean 2.9k / 7.6k, max
  4.9k / 13k at W=12/16) and makes late natural blocks slightly airier
  (natural util 0.853 → 0.810 at W=12). Recommended default: `cw_lazyopen75`.

## 5. Method / tooling

Only `cw_lazyopen75` (and `sequential_fill`) can be re-run with the current
code; the numbers for the other configurations come from the investigation
runs.

- Real pack of blocks 67,000,001–67,001,000 (`cross_worker`, W=12, 20M/worker,
  lookahead 1000) against the `backup-67M` snapshot with `-candidate-dump`;
  real-run util 0.4095 vs offline replay 0.3971 on the same window (fidelity
  within 3%).
- `tests/repack/txstats`: source-stream gas-limit distribution.
- `CrossWorkerTunablePolicy.SetDebugHook` (`cross_worker_debug.go`): streams
  every deferral / seal decision with floors, per-queue frontiers, and
  mark-full state; nil (inert) in production.
- `ReplaySealProbe` (`seal_analysis.go`) + `tests/repack/sealprobe`: capture
  replay with the hook installed; emits per-block seal anatomy
  (`*-blocks.csv`) and the per-batch pending backlog (`*-batches.csv`).
- Artifacts: `exec-data/seal-investigation/` (capture, summaries, probe CSVs).
- Full-run corroboration: `backup/repack/{cross-worker,*}-{1..16}/`
  `summary.json` + `ibp.csv` (natural-vs-forced splits reported above).

## 6. Answers to the motivating questions

- **When is a block marked full?** When a candidate's worst-case reservation
  (`tx.Gas()`, not gas used) fits on no worker at any position at-or-above its
  RAW floor, and the per-candidate mark pass leaves no queue unmarked. For
  independent candidates this is instantaneous — one tx seals the block.
- **Is it one large txn sealing the block?** As the *trigger*, yes — every
  observed natural seal was a large-limit tx (median 18.6M at W=12). But at
  W≥8 the *waste* is dominated by (a) interior floor-holes (46%) and (b) the
  forced boundary drains of the deferral balloon — fixing only the "big tx
  seals" trigger (what `cw_fill21k` did) makes the total worse, because the
  blocks' capacity problem is the frozen holes and the serialized chain drain,
  not the seal timing per se.
- **Did the other configurations registered at the time do better?** At
  W=12/16: `cw_exec_ll` (and `cw_ll_early`) substantially; `cw_fillsender`
  modestly; everything else was equal or worse. Single-lane `sequential_fill`
  fills 0.91+ of the same capacity but yields a serial schedule, so it bounds
  packing waste, not achievable speedup. The follow-ups in §4b then led to
  `cw_lazyopen75`.
