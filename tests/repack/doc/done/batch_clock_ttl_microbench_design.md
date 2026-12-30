# Batch-Clock + TTL-Drop Microbenchmark Emission

Status: proposed
Scope: `tests/repack` (emission strategy + pending TTL drop) and
`tests/microbench` (windowed feeder, on-demand generator). The offline
rebuild / `pack` path keeps its current behavior unchanged.

## 1. Goal

Make the repack microbenchmark measure a **steady-state** block stream produced
under **continuous demand with transaction expiry (TTL)**, instead of packing a
fixed finite batch. This removes the front-load/drain artifacts and, more
importantly, lets the benchmark reflect the real effect we care about: a parallel
executor sustains the offered load while the conflicting backlog is *dropped*
rather than paid down.

## 2. Why a finite batch can't show this (the conservation insight)

With a fixed tx set and **no dropping**, total executed gas and the workload's
dependency structure are conserved regardless of how we pack. Greedy-parallel
packing only **relocates** parallelism in time: high IBP early, conflict-heavy
drain late. The batch-average throughput is pinned by the workload's serial
structure no matter the policy. So a finite-batch microbench cannot show a
throughput *gain* from parallelism — only a redistribution. The front-loaded head
and drain tail we observed are this conservation, not a bug.

**Dropping breaks the conservation.** When conflicting txns expire instead of
being held until forced through, the serial backlog evaporates instead of being
paid down. That is what lets a parallel executor convert parallelism into
sustained throughput. The behavior we want to measure only exists once we allow
loss — which is the opposite of the "no transaction loss" property the offline
rebuild needs. Hence the two paths must diverge.

## 3. The model: input batches as a discrete arrival clock

- **Batch = time window.** The source chain produces ~one block per slot at a
  roughly constant rate, so "the txns observed between two batch boundaries" *are*
  "the demand that arrived in one time window." We reuse `EndTxnBatch` as the
  clock tick. The microbench *generates* batches, so batch size is a free knob.
- **Service cap = one block per slot.** A real chain emits exactly one block per
  slot. We enforce **at most one emitted block per batch** (§7). Excess demand
  does not get an extra block — it waits in pending.
- **TTL drop.** At each batch boundary, pending txns that arrived `TTL` batches ago
  (or earlier) are evicted. Greedy packing naturally leaves *conflicting* txns in
  pending, so TTL reaps the conflict tail endogenously — we never have to label a
  tx "conflicting."
- **Arrival rate = batch size.** To create drop pressure, a batch must carry more
  txns than one block can hold (§6). Batch size is the offered-load knob (the
  discrete analogue of an arrival rate λ); it is the same across policies, so the
  comparison is apples-to-apples on demand.

The pending pool fills over the first `TTL` batches, so the earliest blocks carry
a mild start-up transient (no drops until pending ages to `TTL`). The e2e
benchmark measures all `TargetBlocks` emitted blocks rather than excising a warmup
prefix: the transient is a small fraction and keeping it avoids an arbitrary cutoff
and the extra warmup blocks. (Offline IBP analysis can still drop a prefix from
`ibp.csv` if a strictly steady distribution is wanted.)

## 4. Executor / policy pairing and what is compared

The executor and packing policy are paired:

- **block-stm → `sequential_fill`** (block-stm's natural mode: no precomputed
  schedule needed; 1-worker source order).
- **deterministic-prebuild → the cross-worker policy** (needs the cross-worker
  schedule the policy produces; W workers).
- **block-stm → the cross-worker policy** is run *only* as a control, to compare
  the block-stm and deterministic executors on identical packing.

So the TTL/batch model must work for **both** `sequential_fill` and the
cross-worker policy. Packing — and therefore the emitted stream and the drop set — is
policy-specific (as it already is today). Each emitted stream is then re-executed
under its executor(s); the executor difference shows up as exec time on a common
stream, the packing difference as the stream itself.

## 5. The metric is throughput; drop rate is a diagnostic

What we want to show is **throughput** — txns (or gas) processed per unit
*execution* time — not a drop rate. The cross-worker policy wins, when it wins, by packing
txns into a more parallelizable block: the same slot wall-time executes more
independent work across the W workers. That advantage is measured in phase 2 (exec
time per emitted block under each executor) divided into the block's txn/gas count.

Block capacity follows the existing code and uses the **same rule for both
policies**: each worker has a fixed per-worker gas budget `GasLimit`, and a block's
total capacity is `GasLimit × (the policy's worker count)`. We do **not** equalize
total capacity:

- `sequential_fill`: one source-order lane, block capacity ≈ `GasLimit`.
- the cross-worker policy: W scheduled lanes, block capacity ≈ `Workers × GasLimit`, which
  execute in parallel within one slot.

The larger parallel block executing in the same lane-time *is* the throughput
advantage, so we keep it rather than shrinking cw to match seq.

Drop rate is a **diagnostic**, not the benefit. Every batch offers more demand than
a block can pack, so pending always carries a remainder that eventually expires
(true for uniform and skewed workloads alike). The cross-worker policy will likely drop
*more* — it sheds the txns it cannot place parallelizably — and that is expected:
the dropped conflict tail is the *cost* of keeping blocks parallel, not the reason
cw is faster. We report drop rate to understand what each policy is shedding; the
headline comparison is throughput on the steady-state stream.

## 6. Architecture: an `emissionStrategy` seam in the builder

The only thing that differs between the two paths is *when to emit at a batch
boundary* and *whether to drop*. Encapsulate that in one small interface; keep
`pending`, `pushCandidate`, `replayPending`, `emitPackedBlock`,
`drainCurrentAndPending` as shared builder internals. Strategies live in the same
package and call unexported builder helpers.

```go
type emissionStrategy interface {
    // deferToPending reports that the per-slot service cap is reached: ProcessTx
    // should bypass the policy and enqueue the candidate straight to pending.
    deferToPending() bool
    // notePolicyEmit observes a policy-driven emit during the current window.
    notePolicyEmit()
    // endBatch handles a batch boundary (the clock tick).
    endBatch(b *TxnBatchBuilder, batchID uint64) ([]*EmittedBlock, error)
    // finish handles end-of-stream finalization.
    finish(b *TxnBatchBuilder) ([]*EmittedBlock, error)
}
```

### 6.1 `lookaheadEmission` (rebuild / `pack` / offline — behavior unchanged)

Moves today's `lookaheadBatches`/`batchesSeen` fields off the builder and into the
strategy. No service cap, no drop.

```go
type lookaheadEmission struct{ lookahead, seen uint }

func (l *lookaheadEmission) deferToPending() bool { return false }
func (l *lookaheadEmission) notePolicyEmit()      {}
func (l *lookaheadEmission) endBatch(b *TxnBatchBuilder, _ uint64) ([]*EmittedBlock, error) {
    l.seen++
    if l.lookahead == 0 { l.lookahead = 1 }
    if l.seen%l.lookahead != 0 { return nil, nil }
    return b.drainCurrentAndPending(false)
}
func (l *lookaheadEmission) finish(b *TxnBatchBuilder) ([]*EmittedBlock, error) {
    return b.drainCurrentAndPending(true)
}
```

This reproduces the current `EndTxnBatch`/`Finish` semantics exactly, so the
rebuild path is untouched.

### 6.2 `perBatchEmission` (microbench — force-emit + cap + TTL drop)

```go
type perBatchEmission struct {
    ttl           uint64 // in batches
    windowEmitted bool   // a block already emitted this window (service cap)
}

func (p *perBatchEmission) deferToPending() bool { return p.windowEmitted }
func (p *perBatchEmission) notePolicyEmit()      { p.windowEmitted = true }

func (p *perBatchEmission) endBatch(b *TxnBatchBuilder, batchID uint64) ([]*EmittedBlock, error) {
    var out []*EmittedBlock
    // 1) Emit this window's block (unless the policy already emitted it mid-window).
    if !p.windowEmitted {
        eb, err := b.forceEmitCurrentBlock()
        if err != nil { return nil, err }
        if eb != nil { out = append(out, eb) }
    }
    // 2) Evict the conflict tail: drop pending that arrived >= TTL batches ago.
    if batchID >= p.ttl {
        b.pending.dropOlderThan(batchID-p.ttl, b.onDrop)
    }
    // 3) Open the next window and give survivors first dibs on the fresh block.
    //    replayPending(true) caps the boundary to ONE emitted block (the per-slot
    //    service rate); remaining survivors wait for later boundaries, so a backlog
    //    drains one block per boundary instead of all at once.
    p.windowEmitted = false
    replayEmitted, _, err := b.replayPending(true)
    if err != nil { return nil, err }
    if len(replayEmitted) > 0 { p.windowEmitted = true } // replay filled next slot's block
    out = append(out, replayEmitted...)
    return out, nil
}

func (p *perBatchEmission) finish(b *TxnBatchBuilder) ([]*EmittedBlock, error) {
    // The microbench stops mid-stream and never calls Finish; defined for
    // completeness if a finite caller ever wants the tail flushed.
    return b.drainCurrentAndPending(true)
}
```

`forceEmitCurrentBlock` is a small new builder helper (the first half of today's
`drainCurrentAndPending`): `policy.ForceEmitCurrent()` → `emitPackedBlock`. The
shared `replayPending(stopAfterEmit bool)` replaces the old `replayPendingFully()`:
the lookahead/Finish drains pass `false` (flush as many blocks as pending allows),
while per-batch emission passes `true` to enforce the one-block-per-slot cap.

TTL boundary example: with `TTL=3`, a transaction that arrived in batch 0 becomes
eligible for eviction at the end of batch 3, after the batch-3 boundary has first
emitted the current window's block. It therefore had the original window plus
three later boundary opportunities to be included before expiry.

### 6.3 Unified `ProcessTx` / `EndTxnBatch` / `Finish`

`ProcessTx` becomes strategy-aware but stays one code path:

```go
candidate, err := b.observeCandidate(tx, batchID, sequence, true)
...
entry := pendingEntry{tx, batchID, sequence, candidate.Sender}

if b.emission.deferToPending() {        // service cap: window block already out
    b.pending.enqueue(entry)
    return nil, nil
}
if b.pending.hasSender(candidate.Sender) {
    b.pending.enqueue(entry)
    return nil, nil
}
emitted, included, err := b.pushCandidate(candidate)
if !included { b.pending.enqueue(entry) }
if emitted != nil {
    out = append(out, emitted)
    b.emission.notePolicyEmit()         // per-batch: sets windowEmitted
    if !b.emission.deferToPending() {   // lookahead: replay; per-batch: now capped, skip
        refilled, _, err := b.replayPending(false)
        ...
        out = append(out, refilled...)
    }
}
```

For `lookaheadEmission`, `deferToPending()` is always false and `notePolicyEmit`
is a no-op, so this is byte-for-byte the current behavior.

`EndTxnBatch(batchID uint64)` → `return b.emission.endBatch(b, batchID)`.
`Finish()` → `return b.emission.finish(b)`.

The `batchID` argument is new; callers already have it (source block height in
`pack`/offline; window index in the microbench). Captured candidate metadata
already stores both `BatchID` and `Sequence`, so offline replay can preserve each
transaction's original source batch and position; the replay loop only needs to
thread the current batch-header height into `EndTxnBatch(batchID)`.

### 6.4 Builder field changes

- Remove `lookaheadBatches`, `batchesSeen` from `TxnBatchBuilder` (moved into
  `lookaheadEmission`).
- Add `emission emissionStrategy` and `onDrop func(common.Address, uint64)` (drop hook,
  nil-safe).
- `NewTxnBatchBuilder` / `NewChainTxnBatchBuilder` default to
  `&lookaheadEmission{lookahead: lookaheadBatches}` so existing callers compile
  unchanged. Add `SetEmissionStrategy(emissionStrategy)` and `SetOnDrop(func)` for
  the microbench. (Alternatively pass the strategy in the constructor; keeping the
  `lookaheadBatches` param + a setter is the smaller diff.)

### 6.5 `pendingQueue.dropOlderThan` (sender-suffix semantics)

Dropping a tx necessarily kills that sender's later nonces (a nonce gap can never
execute), so TTL eviction is **sender-suffix**: when a sender's oldest pending tx
expires, drop its entire chain.

Key invariant that makes this exact and cheap: a sender's `ready` entry is always
its *earliest* outstanding nonce, and later nonces (in `blocked[sender]`) always
arrived in later batches (the round-robin generator assigns a sender's nonce k+1 a
strictly later `txIdx`, hence a `batchID ≥` the ready entry's). Therefore **if the
ready entry is expired, the whole sender chain is expired; if it is not, none of
the chain is.** So we test only the head:

```go
// dropOlderThan evicts every sender whose earliest (ready) pending tx arrived in
// batch <= cutoff, removing that sender's whole chain (ready + blocked). onDrop,
// if non-nil, is called once per evicted sender with that sender's lowest dropped
// nonce — its next valid nonce — which is the ready (earliest) entry's nonce. The
// generator regenerates from there; higher nonces are implicitly dropped too.
// Returns total txns dropped.
func (q *pendingQueue) dropOlderThan(cutoff uint64, onDrop func(common.Address, uint64)) int {
    dropped := 0
    kept := q.ready[:0]
    for _, e := range q.ready {
        if e.batchID <= cutoff {
            dropped += 1 + len(q.blocked[e.sender])
            delete(q.blocked, e.sender)
            if onDrop != nil { onDrop(e.sender, e.tx.Nonce()) }
            continue
        }
        kept = append(kept, e)
    }
    q.ready = kept
    return dropped
}
```

With the 10× sender pool (§7), same-sender chains are short and usually length 1,
so this is overwhelmingly a per-tx drop with correct handling of the rare chain.

## 7. Microbench changes (`tests/microbench/repack_e2e_test.go`)

### 7.1 Windowed feeder

Replace the fixed-`NumTxns` feed with a windowed loop:

```
for window i = 0; emittedBlocks < TargetBlocks; i++ {
    for j := 0; j < BatchSize; j++ {
        tx, seq := nextTx()
        out := builder.ProcessTx(tx, /*batchID=*/uint64(i), seq); collect(out)
    }
    out := builder.EndTxnBatch(uint64(i)); collect(out)
}
// no Finish: stop mid-stream, discard the open block and remaining pending
```

Measure (execute + IBP) over all `TargetBlocks` emitted blocks (no warmup excised —
§3). Drop stats are accumulated over the whole feed.

### 7.2 `BatchSize` is the load knob

Set `BatchSize` to overload the emitted block so TTL bites: every batch offers more
txns than a block can pack, leaving a remainder that ages out. Both policies see the
same offered demand (same `BatchSize`); their block capacities differ by design
(§5). Size `BatchSize` (in txns) relative to the larger cw capacity
(`Workers × GasLimit / minGasPerTx`) so both policies are in the overload regime.
The default is **1.5× one block** (`maxTxnsPerBlock`). The calibration sweep (§10)
showed overload only needs to create a droppable tail, not chase block fullness:
fullness is governed by the workload's conflict structure (`NumKeys`), not by
overload — genuinely serial cells stay gas-underfull no matter the overload.

### 7.3 Service cap = one block per batch, for both policies

The cap is enforced by `perBatchEmission` + `deferToPending`, and it must hold for
both policies:

- the cross-worker policy: in the configuration this design targeted (since
  removed), the 21k fill probe held the block open across the window
  (§ "never emits mid-stream"), so the boundary force-emit produces the single
  block. Under extreme overload it *could* hit `allCrossQueuesFull` mid-window;
  if so, `notePolicyEmit` sets `windowEmitted` and the rest of the window's txns
  defer to pending — still one block. The old "never emits mid-stream" property is
  now the feature that gives one gas-full block per slot.
- `sequential_fill`: it **does** emit mid-window when its source-order lane fills.
  The first such emit is this window's block; `notePolicyEmit` then caps the
  window so subsequent arrivals route to pending instead of starting a second
  block. This holds the vanilla packer to one block per slot — the consensus
  reality — so demand beyond one block ages in pending.

If survivors replay into the fresh block at the end of a boundary and that replay
emits a block, that emitted block consumes the next window's service slot before
new arrivals are observed. This is intentional: old pending demand gets first
dibs, and a backlog can spend the next slot before the next arrival batch has a
chance to enter the policy.

### 7.4 On-demand generator with reset-on-drop

Pull per-tx sampling into `nextTx()` (contract via Zipf, keys, rounds), seeded by
the same RNG for determinism. Senders come from a bounded round-robin pool with
**per-sender nonce counters**:

```go
type genSender struct { key *ecdsa.PrivateKey; nextNonce uint64 }
```

`nextTx()` advances round-robin over all senders, using `s.nextNonce++` for the
nonce. The builder's `onDrop(sender, nonce)` hook reports that sender's lowest
dropped nonce — its next valid nonce — and the generator **rewinds** to it
(`s.nextNonce = nonce`), so the sender keeps producing a **contiguous nonce
prefix** (0..k) and stays in rotation. This is exact because a sender is dropped
only when its earliest (ready) nonce is still pending, which by nonce ordering
means *none* of its later nonces were placed — so the ready entry's nonce equals
the sender's emitted count, i.e. the next un-emitted nonce. Suffix-drop removes the
un-emitted tail from pending; the rewind regenerates from there (the generator
derives the dropped count as `oldNextNonce − nonce`). Re-execution of any measured
prefix is valid (no nonce gaps); `hashSlots` is value-agnostic, so prior-block
effects don't invalidate replay.

Reset-on-drop (vs. retiring the sender) keeps the pool full and load balanced: a
sender is reused evenly rather than removed, so the pool never depletes under high
drop rates and no survivor is overloaded into exhausting its balance.

Pool size = `10 × (cw block tx capacity)` ≈
`10 × (Workers × GasLimit / minGasPerTx)`, sized for the larger consumer so
same-sender collisions stay rare for both policies. Fund all pool senders
generously in genesis (a reused sender pays for many transactions over a run).

### 7.5 Setup / config

- `repackE2EConfig`: replace `NumTxns` with `TargetBlocks`, add `BatchSize` and
  `TTL` (batches), and `MaxPending` is *not* used here (that is the rebuild
  mechanism).
- CSV naming includes `TargetBlocks`, `BatchSize`, `TTL` so outputs don't collide.
- `Setup` reporting fields: `TxnsFed`, `TxnsEmitted`, `TxnsDropped`, `TargetBlocks`,
  `BatchSize`, `TTL`.

## 8. Metrics

Over the `TargetBlocks` emitted blocks:

- **Throughput (headline)** = `txnsPerSecExec` and `MgasPerSecExec`, reported
  directly: measured txns / gas over the executor's **execTime**. Since the project
  focuses on transaction execution, execTime is the denominator (the full
  block-processing time would add `validationTime + commitTime`). Executor-dependent
  — the same blocks execute at different speeds under block-stm vs deterministic —
  which is the point.
- **Drop rate** = `TxnsDropped / TxnsFed` — a **diagnostic**, per policy, reported
  as the final accounting (how many txns were included vs dropped) to show what
  each policy sheds. Not the headline; cw is expected to drop more (§5). The
  reported counter is accumulated over the whole feed; because the first few
  batches drop nothing (pending is still filling toward `TTL`), this slightly
  underestimates the steady-state rate. Exact steady-region drop accounting is
  ill-defined here — backlog crosses window boundaries, so per-window fed/dropped
  do not cleanly conserve — so for a precise steady distribution drop a prefix of
  the per-block `ibp.csv` offline.
- **IBP** per emitted block (existing streamed `ibp.csv`), now over a steady
  stream — the distribution is meaningful without a head/drain split.
- **Latency**: batches from arrival to inclusion for included txns (optional;
  derivable from `batchID` at emit minus arrival `batchID`).
- **Pending occupancy** at each boundary and **drops/window** — tuning signals for
  `BatchSize`/`TTL`.

Steady-state pending occupancy ≈ `TTL × (arrival − included)`; drop rate ≈
`max(0, (arrival − included) / arrival)`. These closed forms are sanity checks;
`included` is the policy's actual placed work per slot under its own
`GasLimit × workers` capacity and TTL — so the two policies have different
`included` and therefore different drop rates by design (§5).

## 9. Relationship to the bounded-pending-queue doc

`bounded_pending_queue_emission_design.md` targets the **offline rebuild**: a
bounded foresight window (`MaxPending`) with **no drop**, replacing the lookahead
knob, `Finish` flushes every tx. This doc targets the **microbench**: a batch
clock with **TTL drop** and a one-block-per-slot cap. They are different
mechanisms for different goals and now cleanly separated by the `emissionStrategy`
seam — `lookaheadEmission` (and later a `boundedPendingEmission`) for the rebuild,
`perBatchEmission` for the microbench. This doc **keeps** `EndTxnBatch` as the
clock tick (the bounded-pending doc's proposal to delete it applies only to the
rebuild path and is deferred).

## 10. Edge cases & risks

- **Empty force-emit.** If a window placed nothing (under-load or at start-up),
  `forceEmitCurrentBlock` returns nil — a skipped slot. Harmless; with overload it
  does not happen in the steady region.
- **Replay cost.** `replayPending` re-observes (speculatively executes)
  pending each boundary. With TTL keeping pending bounded at `TTL × overflow`, this
  is far smaller than the unbounded-pending blowup, but `TTL` and `BatchSize` must
  be chosen so steady pending stays tractable. Report pending occupancy to catch
  pathologies.
- **Reset-on-drop balance.** Senders are reused (nonce rewound on drop), not
  retired, so the pool never depletes. Because a reused sender pays for many txns
  over a run, fund pool accounts generously so even high-gas workloads cannot
  exhaust a balance.
- **Calibration.** A gated sweep (`TestRepackE2ECalibration`, `REPACK_CALIBRATE=1`)
  over NumKeys × Zipf × overload found: the conflict axis is **`NumKeys`** (slots per
  contract), not Zipf — Zipf only skews *contract* selection, so with 1000 slots two
  txns on the same hot contract rarely share a slot and IBP stays high (~35) even at
  Zipf=2; the genuinely serial regime is `NumKeys=1` + high Zipf, where the contract
  is the conflict unit and IBP collapses to ~1.7. Those serial blocks are
  gas-underfull (~30%) regardless of overload (a serial chain pins one lane). Drop
  rate is a slow start-up transient (≈0 at ≤2× over a short run). TTL affects only
  the drop diagnostic. Operating point: `BatchSize` = 1.5× one block (enough for a
  droppable tail), `TTL` = 3, `TargetBlocks` = 20.
- **Re-baseline.** Every benchmark number shifts (new feeding model). Intended;
  call it out when comparing to historical results.
- **Executor not in the loop.** Service is fixed at one block/slot regardless of
  executor, so the emitted stream and the drop set are a per-*policy* property,
  produced once and re-executed under each executor. Throughput (the headline) is
  still per-executor — it comes from phase-2 exec time on that common stream. Drop
  rate is therefore executor-independent by design; the stronger "service rate
  scales with measured executor speed" model (where a faster executor produces more
  slots/sec and drops less) is a deliberate future extension, not part of this
  design.

## 11. Implementation order

1. **Builder seam.** Add `emissionStrategy`, `lookaheadEmission` (move
   `lookaheadBatches`/`batchesSeen`), `forceEmitCurrentBlock`, `SetEmissionStrategy`,
   `SetOnDrop`. Thread `batchID` into `EndTxnBatch`. Verify the rebuild/`pack`/
   offline paths are behavior-identical (existing tests green).
2. **TTL drop.** Add `pendingQueue.dropOlderThan` (suffix) + `perBatchEmission`.
   Unit-test drop semantics in isolation.
3. **Microbench feeder.** On-demand `nextTx()` with per-sender nonces, windowed
   loop, reset-on-drop hook, new config/CSV/Setup fields.
4. **Metrics.** Drop rate, goodput, pending occupancy alongside existing IBP.
5. **Calibrate.** Short `BatchSize`/`TTL` sweep; record the operating point.

## 12. Tests

`tests/repack`:
- `dropOlderThan`: single-tx drop; sender-suffix drop (chain length > 1); `onDrop`
  called once per sender; nothing dropped when all newer than cutoff.
- `perBatchEmission`: exactly one block per batch under overload for both a
  mid-window-emitting policy (sequential_fill-like) and a hold-open policy
  (cross-worker-like); survivors replay into the next window; pending stays
  bounded by `TTL × overflow`.
- `lookaheadEmission`: byte-for-byte equivalence with pre-refactor `EndTxnBatch`/
  `Finish` on an existing fixture.

`tests/microbench`:
- Setup yields exactly `TargetBlocks` blocks; each inserts cleanly.
- Each sender's emitted nonces are a contiguous prefix (no gaps) after drops.
- The cross-worker packing emits one schedule per emitted block.
