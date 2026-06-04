# Cross-Worker Repacking Utilization: Investigation Findings

Companion to `utilization_investigation.md`. Status: **done** — corpus numbers
measured (offline sweep + real-run validation), recommendations implemented and
registered, code-reviewed and addressed.

## TL;DR

The baseline `cross_worker_conflict` policy wastes block capacity because of a
*structural* defect in how it places validation (V) tasks, **not** because of
transaction conflicts. The fix is a one-knob change to the validation-worker
selection (Knob B): keep each transaction's V on the same worker as its E (with
a cross-worker fallback). On a conflict-free synthetic stream this lifts
utilization from 0.50/0.625 to **0.9375** at every worker count 2–8. On the
real 67M corpus (blocks 67,000,001–67,010,000, 20M gas/worker) it lifts
`average_packed_utilization` by **+7.6 to +16.5 percentage points at 4–8
workers** — and crucially flattens the baseline's collapse from 0.77 (W=2) to
0.34 (W=8) into a much gentler 0.76 → 0.49. The recommended configuration is
registered as the `cross_worker` policy.

The baseline's defect is worst exactly where parallelism matters most: the more
workers, the more validation tasks scatter and fragment, so the baseline loses
*more* of its nominal capacity as worker count grows — the opposite of what the
per-worker-gas thesis needs.

## Root cause: validation scatter fragments a worker

For every candidate the baseline policy chooses an exec worker and then chooses
a validation worker **independently**, both ranked by smallest idle gap. A
transaction's V must land at a gas position strictly above its E's end
(`validateFloor = eEnd + 1`) so it clears E's execution-completion position in
the executor's packed `(gas, workerID)` order. Because the gap ranking favors
the lowest-ID worker whenever gaps tie, **the validation tasks of many
transactions pile onto one worker (typically worker 0), each at the scattered
gas position dictated by some other worker's E end** (100001, 200001,
300001, …).

Each V is only 1 gas, but it is a *reservation in the middle of the worker's
gas range*. A worker carrying validations at 100001/200001/300001 is split
into ~99 998-gas holes — each just barely too small to host the next ~100k
execution. That worker can then host almost no executions, and the V-floor of
the topmost execution on every other worker (`eEnd + 1`) exceeds the per-worker
limit, so the last slot on each worker cannot validate either. The net effect
is that roughly **half** the aggregate per-worker capacity is unreachable.

This is reproduced exactly on a **conflict-free** synthetic stream (disjoint
read/write sets, so no execFloor/validateFloor conflicts ever apply):

| Policy | W=2 | W=4 | W=8 |
|---|---|---|---|
| `cross_worker_conflict` (baseline) | 0.5000 | 0.6250 | 0.6250 |
| `cw_vlocal` (B1 strict) | 0.9375 | 0.9375 | 0.9375 |
| `cw_vlocalpref` (B1 + fallback) | 0.9375 | 0.9375 | 0.9375 |

Since the stream has zero conflicts, the only thing separating 0.50 from 0.94
is V placement. (`conflict_aware`, which already co-locates V with E, also
reaches 0.9375 — independent corroboration.)

## The fix (Knob B)

`cw_vlocalpref` (registered as **`cross_worker`**) changes only the
validation-worker choice:

- Place V on **E's own worker** at the lowest position `>= validateFloor` that
  fits. This keeps each worker self-contained: `E0, V0, E1, V1, …` pack densely
  with a 1-gas validation slot between executions instead of foreign V
  reservations fragmenting the range.
- If V does not fit on E's worker (only the topmost execution on a near-full
  worker), fall back to the baseline cross-worker search so the candidate is
  not needlessly deferred.

Strict same-worker (`cw_vlocal`) and preferred-with-fallback (`cw_vlocalpref`)
score identically on the synthetic; on the real corpus the fallback variant is
marginally better (fewer premature emits). All variants remain
**executor-accepted**: `TestCrossWorkerTunableSchedulesRunOnPrebuiltExecutor`
confirms the prebuilt deterministic executor parses every schedule, reproduces
the algorithmic executor's receipts, and triggers **zero re-executions**.

## Methodology: capture-once, replay-offline

A real pack run mutates the ~400 GB C-Chain state snapshot, so restoring it
between experiments is prohibitively expensive. Instead the candidate stream
(gas limit, scheduler gas, receipt gas, read/write sets) is **captured once**
during a single real run (`pack -candidate-dump`) and replayed offline against
every policy × worker count (`tests/repack/offline`). The offline harness
drives the **production** `TxnBatchBuilder` + `SummaryBuilder` + policy
unchanged; only the EVM-backed assembler is swapped for one that returns the
captured metadata. Fidelity is validated two ways:

1. `cw_baseline` (the tunable policy in its baseline configuration) reproduces
   `cross_worker_conflict` **bit-for-bit** in offline replay.
2. Offline `cross_worker_conflict` @4 = **0.6494** matches the real
   `summary.json` from the capture run = **0.6588** to within ~1 percentage
   point (the only gap is the documented fixed-metadata approximation — the
   real builder re-observes a candidate per pending replay; the capture fixes
   each candidate's first observation).

## Results on the 67M corpus (blocks 67,000,001–67,010,000, 20M/worker)

`average_packed_utilization`, offline replay of the captured stream
(136,115 txs over 10,000 source blocks):

| Policy | W=2 | W=3 | W=4 | W=5 | W=6 | W=7 | W=8 |
|---|---|---|---|---|---|---|---|
| `cross_worker_conflict` (baseline) | 0.768 | 0.777 | 0.649 | 0.535 | 0.448 | 0.386 | 0.340 |
| `cross_worker` (= `cw_vlocalpref`) | 0.764 | 0.748 | 0.726 | 0.669 | 0.612 | 0.545 | 0.494 |
| **Δ (pp)** | −0.5 | −2.9 | **+7.6** | **+13.4** | **+16.5** | **+15.9** | **+15.3** |

Mean Δ across W=2–8 is **+9.3 pp** (baseline avg 0.558 → 0.651). The fix is a
clear, large win at 4–8 workers and a wash at 2–3 (within the ~1pp
metadata-approximation noise at W=2; a real ~3pp dip at W=3). The baseline's
utilization *falls* as workers increase (fragmentation compounds); the fix
keeps it far flatter.

Real-run confirmation (the literal goal command with `-policy cross_worker`,
`-workers 4`, full pipeline including EVM execution): `average_packed_utilization`
= **0.7192** vs the real baseline `cross_worker_conflict` = **0.6588** — a real
**+6.0 pp** at 4 workers (303 → 289 denser packed blocks). The offline harness
predicted 0.7258 (within 0.7 pp). The harness is doubly validated: replaying
either policy on *either* capture (baseline-generated or cross_worker-generated)
lands within ~1 pp of that policy's real summary, so the captured metadata is
policy-insensitive enough to trust the full 2–8 offline sweep above.

## Knob A / Knob C secondary sweeps (layered on the winning Knob B)

| Variant | W=2 | W=4 | W=6 | W=8 | Verdict |
|---|---|---|---|---|---|
| `cross_worker` (ExecMinGap) | 0.764 | 0.726 | 0.612 | 0.494 | recommended |
| `cw_bestfit` (Knob A, consolidate) | **0.824** | 0.584 | 0.396 | 0.298 | helps W=2 only, craters at high W |
| `cw_worstfit` (Knob A, spread) | 0.764 | 0.726 | 0.612 | 0.494 | ≡ baseline exec (degenerate) |
| `cw_c1_10` (Knob C1, 10% gap-defer) | 0.761 | 0.731 | 0.593 | 0.496 | neutral (±0.5pp) |
| `cw_c1_20` / `cw_c1_30` | ~0.761 | ~0.721 | ~0.59 | ~0.49 | neutral |
| `cw_c2` (Knob C2, oversized-defer) | 0.764 | 0.726 | 0.612 | 0.494 | no-op (no oversized singletons at 20M/worker) |

Takeaways:

- **Knob A (exec selection)** is a *trade*, not a free win: consolidating
  (`bestfit`) packs low-worker-count blocks denser (+6pp at W=2) but starves
  workers at high counts (−20pp at W=8). The recommended spread (`ExecMinGap`)
  is the right default for the 2–8 range; `bestfit` is worth considering only
  if the deployment pins a low worker count.
- **Knob C (deferral)** moves utilization < ±0.6pp on this corpus and is not
  worth its re-evaluation cost. C2 is inert here because no transaction's
  `tx.Gas()` approaches the 20M per-worker limit. (Deferral would matter on a
  corpus with frequent oversized singletons or a much smaller per-worker
  limit.)

All variants pass `TestCrossWorkerTunableSchedulesRunOnPrebuiltExecutor` (the
prebuilt deterministic executor accepts every schedule, receipts match the
algorithmic executor, zero re-executions), so none violate an executor
invariant.

## Cross-check against the other policies

On the same captured corpus, `cross_worker` dominates both existing
alternatives at every worker count:

| Policy | W=2 | W=4 | W=6 | W=8 |
|---|---|---|---|---|
| `cross_worker` (recommended) | 0.764 | 0.726 | 0.612 | 0.494 |
| `conflict_aware` | 0.498 | 0.249 | 0.166 | 0.125 |
| `sequential_fill` | (1 worker-equivalent; far lower) | | | |

`conflict_aware` underfills badly (it co-locates each conflicting chain onto the
busiest queue and emits roughly one block per source batch), confirming that the
right lever is *spreading* execution across workers while keeping each tx's
validation local — exactly what `cross_worker` does.

## Pending-queue ordering and the emit trigger (negative result)

A natural follow-up: rank the pending (deferred) queue by gas so larger
reservations are placed first (first-fit-decreasing), and/or keep a block open
to fill its gaps instead of sealing it the moment a large candidate does not
fit. Both were implemented and measured; **neither yields a correct
improvement on this corpus**, for an instructive reason.

**Why FIFO pending order is load-bearing, not incidental.** The builder retries
deferred candidates in source order. That is the *only* unconditionally correct
order: if an earlier-source writer `A` is deferred and a later-source reader `B`
of the same key is placed first, `B` executes against state without `A`'s write
— a stale read that diverges from sequential execution. The conflict floors
cannot fix this; they order by *placement*, not source order. The current
emit-on-no-fit path is correct precisely because it emits and **replays the
deferred candidate onto the fresh block before processing any later candidate**,
so source order is preserved.

- **Gas-ranked pending (`-pending-order gasdesc`):** deferral is rare here (the
  V-local policy admits a candidate whenever any worker fits), and the few
  deferred candidates replay into a *fresh* block with ample room, where order
  barely affects fit. The pending queue (`pending_queue.go`, `PendingGasDesc`)
  reorders deferred candidates by gas reservation; per-sender (nonce) order is
  preserved regardless because the builder keeps at most one transaction per
  sender in the queue (the rest wait in the blocked pool). An offline-only,
  non-default experiment.

- **Defer-no-fit-to-fill-the-block (`cw_fill*`, MarkFullProbeGas):** keeping a
  block open and deferring the large no-fit candidate looks spectacular —
  `cw_fill21k` reaches **0.98 @W2 / 0.90 @W4** — but *only* because it places
  later conflicting candidates ahead of the deferred one, violating sequential
  order. The conflict-safe version (defer every later candidate that conflicts
  with anything already deferred) is correct but **worse than `cross_worker`**
  (W4 0.567 vs 0.726, W8 0.333 vs 0.494): on a chain with hot contracts, the
  first deferred transaction touching a popular contract taints the whole
  conflict chain, so the block starves and emits under-filled. Probe size is
  irrelevant once the cascade starts (`cw_fill21k` ≡ `cw_fill100k`). All
  `cw_fill*` variants are executor-accepted (zero re-executions) — they are
  *correct*, just unhelpful.

**Takeaway.** The streaming source-order constraint plus this corpus's conflict
density means the remaining gap — especially at high worker counts — is largely
*fundamental*, not recoverable by reordering or deferral. `cross_worker`
(Knob B) captures the structurally recoverable utilization; the apparent
headroom above it requires breaking sequential semantics. (On a low-conflict
corpus the emit-probe would help correctly; it is retained behind
`MarkFullProbeGas` for that case.)

## Relaxed semantics: reordering for a big additional win (`cw_fillsender`)

The negative result above holds only under constraint #4 (repacked receipts/state
must match the *original* sequential execution). If that is relaxed — the
repacked chain may diverge from the original execution as long as it stays an
internally-consistent valid chain — the emit-trigger probe becomes a large win.

`cw_fillsender` = V-local + emit-probe (keep the block open, defer no-fit
candidates) + **sender-only** deferral taint: it lets cross-sender state
conflicts reorder, deferring only later transactions *from a sender that already
has a deferred transaction* (the per-sender ordering relevant to nonces).
Measured on the real pipeline at 4 workers (full EVM execution, blocks accepted
into the chain):

| policy @W4 (real run) | utilization | blocks | padding gas |
|---|---|---|---|
| `cross_worker_conflict` (baseline) | 0.6588 | 303 | 1.52e9 |
| `cross_worker` (V-local, strict) | 0.7192 | 289 | 1.86e9 |
| **`cw_fillsender` (V-local + reorder)** | **0.8990** | 234 | **9.7e7** |

That is **+18 pp over V-local and +24 pp over the original baseline**; best
blocks reach 79.86M/80M = 99.8% full and padding gas drops ~20×. Offline sweep
(sender-enriched capture) shows the full shape: ~0.98 at W=2–3, 0.87 at W=4,
tapering to ~0.52 at W=8 (high worker counts are limited by the workload's
intrinsic parallelism — there is not enough independent work to fill 8 lanes
densely regardless of packing).

### What "valid chain" means here — a caveat that applies to the baseline too

Investigating validity surfaced a pre-existing fact: **every repack variant,
including today's baseline, emits blocks whose per-sender nonces are out of
order.** `verify_nonce` finds 130 such violations in the `cross_worker` output
and 215 in `cw_fillsender`'s. The cause is structural to the pipeline, not to
any one policy:

- A block's transactions are ordered by **validation (commit) position**, not
  by sender/nonce.
- The packer runs under `SkipRepackAccountChecks`, so nonce/balance are not
  enforced during repacking.
- Same-sender transactions *do* conflict on the sender account key, so the
  existing floors order them correctly **when placed in source order**; but the
  deferral/pending machinery can place a later-source transaction ahead of an
  earlier deferred one across block boundaries, and no per-tx floor can undo
  that (the floor faithfully orders by placement, which is what got inverted).

So in this research the operative validity bar is **OCC-executor
consistency** — the prebuilt deterministic executor parses the schedule,
reproduces the algorithmic executor's receipts, and triggers zero
re-executions. `cw_fillsender` meets that bar
(`TestCrossWorkerTunableSchedulesRunOnPrebuiltExecutor`), the same bar the
baseline meets. Under it, the +18–24 pp win is real.

Strict validator validity (monotone per-sender nonces in block order) is now an
**unconditional builder invariant**: a sender explicitly orders its own
transactions by nonce, so the repacker must never commit them out of that order.
The `pendingQueue` (`pending_queue.go`) enforces this structurally: it keeps at
most one transaction per sender eligible (`ready`) at a time and parks that
sender's later transactions in a blocked pool (`map[sender][]pendingEntry`),
promoting the next only when the earlier one is placed. A later transaction is
therefore never even offered to the policy ahead of an earlier one, and blocked
transactions aren't re-observed while they wait. It applies to
every policy and every run with no opt-out, drives per-sender nonce violations to
**zero at every worker count, at essentially no utilization cost**, and fixes the
baseline's violations for free. (The off-vs-on numbers below were measured during
development before the guard was made unconditional.)

Offline (per-sender nonce-order proxy = source order):

| policy @W4 | util (guard off → on) | nonce violations (off → on) |
|---|---|---|
| `cross_worker` (baseline V-local) | 0.727 → 0.732 | 146 → **0** |
| `cw_fillsender` | 0.873 → 0.873 | 319 → **0** |

Real-run confirmation — `cw_fillsender -workers 4` (guard on by default), full
EVM execution, `verify_nonce` on the emitted leveldb:
**util 0.8863, 0 per-sender nonce violations across all 238 blocks / 136,115
txs.** (The guard costs ~1.3 pp vs the unguarded 0.899 — its extra hold-backs
shift the real grouping slightly — still +16.7 pp over V-local and +22.7 pp over
baseline.)

So under relaxed semantics the recommended policy is **`cw_fillsender`** (guard
on by default): ~0.89 utilization at W=4 with a chain that is both
OCC-consistent *and* per-sender nonce-valid. Cross-sender state still diverges
from the original chain (accepted by assumption). Verified hermetically
(`TestEnforceSenderOrderHoldsLaterSameSenderBehindPending`,
`TestEnforceSenderOrderEmittedBlocksKeepNonceOrder`), offline on the real
capture, and on the real emitted blocks.

**Packing-stage cost.** The guard holds later same-sender candidates back, so
they are re-observed (re-executed) on each retry; the real run was ~3× slower
than the unguarded one. The deferral thrash is real — acceptable for offline
repacking, but a candidate-cache (memoize the first observation's metadata
instead of re-running the EVM) would remove most of it if pack latency matters.

### Tooling added for this

- `pack -candidate-dump` now records the sender; `tests/repack/offline` reports
  a `nonceViol` column (per-sender out-of-order commits per run).
- `tests/repack/verify_nonce` scans an emitted-block leveldb and counts
  per-sender nonce-order violations against recovered senders.

## Recommendation

Two regimes:

- **If repacked execution must match the original chain** (strict semantics):
  adopt `cross_worker` (= `cw_vlocalpref`) — same-worker validation placement
  with cross-worker fallback. Localized change to one selection function, no
  packing-stage cost, every executor-correctness invariant preserved, +9.3 pp
  mean and up to +16.5 pp at high worker counts. Reordering/deferral cannot help
  further under this constraint (the conflict cascade negates it).

- **If the repacked chain may diverge** (only internally-consistent required,
  which is already the bar today's pipeline meets): adopt **`cw_fillsender`** —
  V-local + emit-probe. Real **0.886 at W=4 (+16.7 pp over V-local, +22.7 pp over
  baseline)**, ~0.98 at W=2–3, with **zero per-sender nonce violations** (a
  validator-valid chain; only cross-sender state diverges from the original).

The per-sender ordering guard applies unconditionally to **both** options — it
makes the strict-semantics `cross_worker` output nonce-valid too (the previous
pipeline emitted nonce-out-of-order blocks).

Knob A/C tuning on top of either is corpus-specific and not recommended as a
default.
