# Max-Age Emission: Replace the Lookahead Barrier With Per-Transaction Aging

Status: implemented (2026-09-10), each step reviewed. Decisions in §9 are resolved; §10
records where the implementation deviates from the plan and what remains to be run. The
aging scope this document describes (open block and pending) is `-emission maxage-all`;
the shipped default `maxage` ages only pending transactions, see §10. Companion to `doc/done/batch_clock_ttl_microbench_design.md`, which introduced
the per-batch TTL *drop* for the microbench; this note introduces the analogous per-batch
*force-emit* for the rebuild path.

Terminology used throughout:

- **source block / batch**: one input block; its height is the `batchID` every driver
  passes to `ProcessTx` and `EndTxnBatch`.
- **open block**: the block the policy is currently filling. The code calls it the
  *current* block (`ForceEmitCurrent`, `forceEmitCurrentBlock`, `assembler.current`).
- **pending**: the builder's `pendingQueue` of deferred candidates.
- **natural emission**: the policy sealed a full block during a push (`Forced=false`).
  **Forced emission**: the builder sealed the open block via `ForceEmitCurrent`
  (`Forced=true`).
- **`L`**: the `-lookahead-batches` value (`Constraints.LookaheadBatches`), normalized to
  at least 1. In the new code it is `maxAgeEmission.maxAge`.
- **stale** (at a boundary with cutoff `c`): a tx with `BatchID <= c`. **young**: not stale.

## 1. Goal

Today the rebuild path (`pack`, `offline`, `sealprobe`, `seal_analysis`, `offline_metrics`)
force-flushes **everything** once every `L` source blocks (1000 in `repack.sh` and in the
`offline` default). Replace that global barrier with a per-transaction bound:

> A transaction from source block `B` must be in an emitted block before any transaction
> from source block `B + L` is offered to the policy.

Only transactions that have reached the age limit are forced out. Younger transactions,
whether in the open block or in pending, are left alone. The operating range is
`L > 10`, typically 1000 or more (§9).

## 2. Current behavior

| Piece | File | Role today |
|---|---|---|
| `TxnBatchBuilder.ProcessTx` | `builder.go` | Observes a tx, offers it to the policy, commits on include, enqueues to pending on defer, replays pending after a natural emission. |
| `TxnBatchBuilder.EndTxnBatch(batchID)` | `builder.go` | Delegates to `emission.endBatch(b, batchID)`. |
| `lookaheadEmission` | `emission.go` | Counts boundaries (`seen`); every `L`-th boundary calls `drainCurrentAndPending(false)`. **Ignores `batchID`.** |
| `drainCurrentAndPending(false)` | `builder.go` | Non-filler policies: force-emits the open block, replays *all* pending into fresh blocks until replay stalls, leaves the last under-filled block open. |
| `drainFiller(false)` | `builder.go` | `PendingBeforeEmitFiller` policies (`very_bad`): tops off the open block from pending (bad-pack pass, then gas-fit pass, one block at a time), never force-emits at a boundary. |
| `pendingQueue` | `pending_queue.go` | Per-sender-ordered deferred set. Every entry already carries `batchID`. Has `dropOlderThan(cutoff)` (used only by `perBatchEmission`). |
| `Candidate.BatchID` | `model.go` | Populated on every observation *and* re-observation with the origin batch (`replayPending` re-observes with `entry.batchID`), and travels into `PackedTx.Candidate`. |
| Drivers | `pack/main.go`, `offline_replay.go`, `seal_analysis.go`, `offline_metrics.go` | All call `ProcessTx(tx, sourceHeight, seq)` and `EndTxnBatch(sourceHeight)` once per source block. |

**Provenance is already tracked.** `Candidate.BatchID` and `pendingEntry.batchID` are the
source height on every rebuild-path driver. What is missing is (a) the *oldest* batch inside
the open block, and (b) an emission strategy that looks at ages instead of counting
boundaries.

Policies (`sequential_fill`, `conflict_aware`, `cross_worker_*`, `very_bad`) hold no
candidate buffer other than their open block and have no batch or lookahead state. The
cross-worker policies keep per-block probe taint sets that can refuse a re-offered tx
until the block seals; §5.2's second case covers that: the builder force-seals the open
block and re-offers the stale tx against the fresh one, whose taint sets are empty.
Policies do not change.

### Why the barrier is the wrong shape

- A tx ingested right after a barrier can wait ~1000 source blocks; one ingested just
  before waits ~0. Latency is a sawtooth, not a bound.
- Every barrier produces a burst: an under-filled `Forced` block plus a drain of the whole
  pending set, regardless of whether anything in it is old.
- The trigger is `seen % L`, i.e. how many `EndTxnBatch` calls happened, not which source
  blocks the un-emitted txs came from.

## 3. Semantics

### 3.1 Definition

At `EndTxnBatch(H)` (called after the last tx of source block `H`, before the first tx of
`H+1`):

```
if H + 1 < L: nothing is stale yet
cutoff = H + 1 - L
stale(tx) = tx.BatchID <= cutoff
```

Before `EndTxnBatch(H)` returns, every stale transaction is inside an emitted block.

Equivalently: a tx from block `B` may be co-packed only with txs from blocks
`B .. B+L-1`, and is sealed before block `B+L` is ingested. (`L = 1` seals everything at
every boundary. That is slightly stricter than today's `-lookahead-batches 1`, which leaves
the last replay block open across the boundary; see §9.)

Caller contract for `EndTxnBatch`, now load-bearing: batch IDs passed to `ProcessTx` are
nondecreasing, and `EndTxnBatch(H)` is called with the ID of the batch just fed. All current
drivers and tests satisfy this.

### 3.2 Invariants

1. **Age bound.** After `EndTxnBatch(H)` returns, neither the open block nor pending holds a
   tx with `BatchID <= cutoff`.
2. **No spurious work.** If nothing is stale at a boundary, the boundary emits nothing and
   makes no policy call.
3. **Per-sender order** is unchanged. The stale replay dequeues only `ready` entries; a
   sender's ready entry is always its oldest (nondecreasing batches, nonce order), so
   promoting a blocked sibling after a placement keeps nonce order.
4. **Young txs are never sealed on their own account.** A young tx ends up in a forced block
   only because it shares the open block with a stale tx, or because the open block had to
   be sealed to make room for a stale pending tx that did not fit it (§5.2).
5. `Finish()` is unchanged: it drains everything.
6. `perBatchEmission` (microbench) is untouched in behavior.

## 4. Where un-emitted transactions live

1. **The open block.** Every include goes through `pushCandidate` → `CommitCandidate`; every
   emission (natural or forced) goes through `emitPackedBlock`. A policy never returns an
   emitted block together with an included candidate (`pushCandidate` errors on that). The
   builder therefore maintains `openOldestBatch` itself:
   - on include: `openOldestBatch = min(openOldestBatch, candidate.BatchID)`;
   - in `emitPackedBlock`, when `block != nil`: reset to `math.MaxUint64`.
   `EmitCurrent` returns a nil block only for an empty packed block, when the value is
   already `MaxUint64`.
2. **Pending.** `pendingEntry.batchID` exists. Since a sender's ready entry is its oldest,
   `oldestBatch() = min over ready` is exact.

Staleness check: `openOldestBatch <= cutoff || pending.oldestBatch() <= cutoff`, O(|ready|).

## 5. Boundary algorithm

```go
// flushOlderThan guarantees that when it returns, no transaction with
// BatchID <= cutoff remains in the open block or in pending.
func (b *TxnBatchBuilder) flushOlderThan(cutoff uint64) ([]*EmittedBlock, error) {
	var out []*EmittedBlock
	for {
		// 1) Pull stale pending txs into the open block, one block at a time
		//    (stopAfterEmit=true). See replayPendingOlderThan.
		emitted, err := b.replayPendingOlderThan(cutoff)
		if err != nil { return nil, err }
		out = append(out, emitted...)
		if len(emitted) > 0 {
			continue // a natural emission opened a fresh block; run step 1 against it
		}
		staleOpen := b.openOldestBatch <= cutoff
		stalePending := b.pending.oldestBatch() <= cutoff
		if !staleOpen && !stalePending {
			break
		}
		// 2) Seal the open block: it holds stale txs, or a stale pending tx did not
		//    fit it (the policy deferred without sealing) and needs a fresh block.
		sealed, err := b.forceEmitCurrentBlock()
		if err != nil { return nil, err }
		if sealed == nil {
			// Unreachable: every policy widens an empty block for an oversized
			// singleton, so a stale tx always fits a fresh block. Loop guard only.
			return nil, fmt.Errorf("stale candidate (batch <= %d) not placeable in an empty block by policy %s", cutoff, b.policy.Name())
		}
		out = append(out, sealed)
	}
	// 3) Young pending txs get first dibs on the fresh open block, as ProcessTx does
	//    after a natural emission. Under PendingFIFO they come out by sequence, i.e.
	//    oldest source block first. Non-forcing: the block stays open.
	refilled, _, err := b.replayPending(replayOpts{maxBatch: allBatches})
	if err != nil { return nil, err }
	return append(out, refilled...), nil
}

// replayPendingOlderThan places stale pending txs into the open block and returns
// as soon as one block is emitted, so every block is packed the way the live
// stream packs it. Non-filler policies: a single first-pass replay. Filler
// policies (very_bad): drainFiller's per-block shape, bad-pack then gas-fit
// top-off, restricted to stale entries.
func (b *TxnBatchBuilder) replayPendingOlderThan(cutoff uint64) ([]*EmittedBlock, error) {
	stale := replayOpts{stopAfterEmit: true, maxBatch: cutoff}
	out, _, err := b.replayPending(stale)
	if err != nil || len(out) > 0 { return out, err }
	if _, ok := b.policy.(PendingBeforeEmitFiller); ok {
		stale.retry = true
		out, _, err = b.replayPending(stale)
	}
	return out, err
}
```

Termination: every iteration of the outer loop emits at least one non-empty block or
exits, and no tx joins the un-emitted set during the flush. Every block *created* inside
the loop holds at least one stale tx (a stale tx is placed no later than its first offer
against an empty block); only the initial open block can be sealed young-only (§5.2,
second case). So emissions are at most one plus the number of stale txs, and iterations
are at most emissions plus one.

Why `stopAfterEmit=true` in step 1: `retry=true` (`RetryPushCandidate`) is reserved for
topping off the block that already deferred those candidates. If the top-off pass ran on
past a natural emission it would gas-fit-fill the *fresh* block, dissolving the RAW chains
`very_bad` is meant to build; `TestVeryBadBuilderBoundaryDrainBadPacksBlockAfterOverflow`
pins that property. Stopping at the emission and re-running step 1 keeps
`drainFiller`'s per-block structure.

Why stale-pending-first, then seal: sealing first would produce two forced blocks, the
second typically a near-singleton. Filling the open block with the stale entries and
sealing once gives one fuller block.

Blocks emitted naturally inside step 1 carry `Forced=false`; only the step-2 seals are
`Forced=true`.

### 5.1 Worked example (`L = 3`, sequential-style policy)

```
source block:      10        11        12        13
txs:               a b       c         d e       f
boundary H:        10        11        12        13
cutoff = H+1-3:    8         9         10        11
```

- Boundaries 10 and 11: nothing is that old. No action.
- Boundary 12: `cutoff = 10`. Suppose `a` was included and `b` deferred. Both are stale.
  Step 1 replays `b` into the open block (`[a c d e b]` if it fits). Step 2 seals it, one
  `Forced` block. Step 3 replays young pending; the fresh block stays open.
- Boundary 13: `cutoff = 11`. `c` was sealed with `a`, so nothing is stale and nothing
  happens.
- Contrast with the old counter: with `L = 3` it flushes at boundaries 12 and 15 no matter
  what is old. So `f` (block 13) would be sealed at boundary 15 regardless; under the age
  rule it is sealed at 15 only if still unemitted then (cutoff 13), and a tx from block 14
  is not touched until boundary 16.

### 5.2 Worked example: stale tx that does not fit the open block

Open block `[x y]` (young, block 20), pending `[s]` from block 11, `L = 10`, `H = 20`,
`cutoff = 11`. Step 1 offers `s`; it does not fit.

- Policy that seals on non-fit (`sequential_fill`, `very_bad`): `[x y]` is emitted
  naturally, step 1 returns, the loop continues; `s` is placed into the fresh block,
  `staleOpen` is true, step 2 seals `[s]`. Two blocks: one natural, one forced.
- Policy that defers on non-fit (cross-worker probe): step 1 places nothing, `stalePending`
  is true, step 2 force-seals `[x y]`; next iteration places `s` and seals `[s]`. Two
  forced blocks, the first holding no stale tx.

Either way this only happens when a stale tx is *both* deferred *and* not placeable in
the open block, and it is the unavoidable cost of the guarantee.

## 6. Step-by-step implementation

Steps 1 to 3 are behavior-preserving; step 4 is the switch; step 5 removes the dead path.

### Step 1: `pendingQueue` age queries (`pending_queue.go`, `pending_queue_test.go`)

```go
// oldestBatch returns the smallest batchID among deferred transactions, or
// math.MaxUint64 when the queue is empty. Scanning ready is exact because a
// sender's ready entry is always its oldest (see dropOlderThan).
func (q *pendingQueue) oldestBatch() uint64

// dequeueOlderThan is dequeue restricted to ready entries with batchID <= maxBatch.
// The caller must follow up with placed or restore, as with dequeue.
func (q *pendingQueue) dequeueOlderThan(maxBatch uint64) (pendingEntry, bool)
```

`dequeue()` becomes a one-line wrapper over `dequeueOlderThan(math.MaxUint64)`, kept
only for `pending_queue_test.go`; production code calls `dequeueOlderThan`. Priority
(`PendingGasDesc` / sequence) is unchanged within the filtered subset. No predicate helper
is needed. `pending_queue.go` gains a `math` import.

Tests: `oldestBatch` on empty and mixed queues; `dequeueOlderThan` skips young ready
entries and keeps priority among stale ones; after `placed`, a promoted blocked sibling that
is stale is returned by the next `dequeueOlderThan`, a young one is not.

### Step 2: open-block age tracking (`builder.go`)

- Field `openOldestBatch uint64` on `TxnBatchBuilder`, initialized to `math.MaxUint64` in
  `NewTxnBatchBuilder`.
- `pushCandidate`: after a successful `CommitCandidate`,
  `b.openOldestBatch = min(b.openOldestBatch, candidate.BatchID)`.
- `emitPackedBlock`: once `block != nil`, reset to `math.MaxUint64`.
- `func (b *TxnBatchBuilder) hasStale(cutoff uint64) bool`.

Tests (scripted policy, fake assembler): `TestTxnBatchBuilderTracksOpenOldestBatch`
(include batches 3 then 5, assert 3; force-emit, assert `MaxUint64`; include batch 7,
assert 7; a natural emission followed by the pending replay lands on the replayed
batch) and `TestTxnBatchBuilderHasStaleSeesPending` (the pending leg of `hasStale`).

### Step 3: filtered pending replay (`builder.go`)

Replace `replayPending(stopAfterEmit, retry bool)` with:

```go
type replayOpts struct {
	stopAfterEmit bool
	retry         bool
	// maxBatch limits replay to entries with batchID <= maxBatch. There is no
	// zero-value default: 0 is a real cutoff (L=1 at H=0), so "no filter"
	// callers pass allBatches explicitly.
	maxBatch uint64
}

// allBatches is the replayOpts.maxBatch value that disables the age filter.
const allBatches uint64 = math.MaxUint64

func (b *TxnBatchBuilder) replayPending(o replayOpts) ([]*EmittedBlock, bool, error)
```

Inside, `b.pending.dequeue()` becomes `b.pending.dequeueOlderThan(o.maxBatch)`; nothing
else changes. Update the six existing calls across four functions (`ProcessTx`,
`drainCurrentAndPending`, `drainFiller` twice, `perBatchEmission.endBatch` twice) to pass
`maxBatch: allBatches`. Then add `replayPendingOlderThan` from §5, with a test that the
filtered, stop-after-emit replay places only stale entries and stops at the first natural
emission (`TestTxnBatchBuilderReplayPendingOlderThanFiltersAndStopsAfterEmit`).

### Step 4: `flushOlderThan` and the new emission strategy (`builder.go`, `emission.go`)

- Add `flushOlderThan` from §5.
- Replace `lookaheadEmission` with:

```go
// maxAgeEmission bounds how long a transaction may wait: at the boundary of
// source batch H it force-emits every transaction whose origin batch is
// <= H + 1 - maxAge, and nothing else. It never drops a transaction.
type maxAgeEmission struct{ maxAge uint64 }

func newMaxAgeEmission(maxAge uint) *maxAgeEmission // normalizes 0 -> 1, converts to uint64

func (m *maxAgeEmission) deferToPending() bool { return false }
func (m *maxAgeEmission) notePolicyEmit()       {}

func (m *maxAgeEmission) endBatch(b *TxnBatchBuilder, batchID uint64) ([]*EmittedBlock, error) {
	if batchID+1 < m.maxAge {
		return nil, nil
	}
	cutoff := batchID + 1 - m.maxAge
	if !b.hasStale(cutoff) {
		return nil, nil // fast path: no policy call, no replay
	}
	return b.flushOlderThan(cutoff)
}

func (m *maxAgeEmission) finish(b *TxnBatchBuilder) ([]*EmittedBlock, error) {
	return b.drainCurrentAndPending() // after step 5; drainCurrentAndPending(true) before
}
```

- `NewTxnBatchBuilder` keeps its signature and constructs `newMaxAgeEmission(lookaheadBatches)`.
  No driver changes.
- Delete the `seen` counter. Document the caller contract from §3.1 on `EndTxnBatch`.

### Step 5: dead-code cleanup (`builder.go`), in scope for this change

After step 4, `drainCurrentAndPending(false)` and `drainFiller(false)` have no callers.
Remove the `flushTail` parameter and the `!flushTail` branches. Both strategies' `finish`
(`maxAgeEmission` and `perBatchEmission`) then call `drainCurrentAndPending()`.

### Step 6: naming and documentation

- Keep `Constraints.LookaheadBatches` and the `-lookahead-batches` flag names so
  `repack.sh` and existing scripts keep working. New help text: "Maximum number of source
  blocks a transaction may wait before the builder seals it into a block (1 = seal every
  source block)." (`sealprobe` and `ibp_explore` use the lowercase,
  unterminated style of their sibling flags.) `pack/main.go` keeps its default of 1;
  `offline`, `sealprobe`, `ibp_explore` keep 1000.
- `grep -rn lookahead tests/repack` and update every comment that describes the barrier
  (at least: `TxnBatchBuilder`, `EndTxnBatch`, `SetPerBatchEmission`, `replayPending`,
  `drainCurrentAndPending`, `EmittedBlock.Forced` in `builder.go`; `emissionStrategy` in
  `emission.go`; `PendingBeforeEmitFiller` in `policy.go`, whose "before a batch-boundary
  force-emit" paragraph now describes `replayPendingOlderThan`, with `drainFiller` being
  `Finish`-only; `ForcedBlockCount` / `Forced` in `summary.go`; `offline_replay.go`,
  `offline_metrics.go`, `ibp_explore/main.go`; `model.go`).
- `offline/main.go`: add a `forced_block_count` column (from `Summary.ForcedBlockCount`)
  appended last in the CSV header/rows (after `max_packed_block_gas`, so positional
  consumers of existing `-out` files keep working) and a `forced` column in the stdout
  table (both `Printf` formats change together), so the acceptance run in step 8 can
  compare it. Today `offline` prints neither the summary JSON nor that field.
- README: shorten the "Pending Replay And Drain Semantics" section (drains are
  `Finish`-only now), add an "Emission And Max Age" section that links
  `doc/done/max_age_emission_design.md` (the path this document has after the move).
- Move this document to `doc/done/` when merged.

### Step 7: tests

**Existing tests whose assertions change** (stale txs are now sealed instead of left open):

- `builder_test.go` `TestTxnBatchBuilderEndTxnBatchFlushesOnlyOnLookaheadBoundary`: same
  outcome (`L=2`, one block of two txs at boundary 2). Rename to
  `...FlushesOnlyWhenATxReachesMaxAge`, update the comment.
- `builder_test.go` `TestTxnBatchBuilderBoundaryDrainKeepsLastUnderfilledCurrentBlock`:
  today `[tx0 tx2]` sealed and `tx1` replayed into an open block. New: `tx1` (stale,
  batch 1) is pulled into the open block first, one `Forced` block `[tx0 tx2 tx1]`, nothing
  open, pending empty. Rename to `...StalePendingPulledIntoBlockBeforeSeal` (since
  renamed `...BoundaryStalePendingPulledIntoOpenBlock`, see §10).
- `very_bad_builder_test.go` `TestVeryBadBuilderPreEmitFillTopsOffOpenBlockAtBoundary`
  (since folded into `TestVeryBadBuilderBoundaryTopOffKeepsBlockOpen`, see §10)
  (`L=2`, boundary 2, cutoff 1): today no emission, four txs left open. New: one `Forced`
  block `[tx0 tx1 tx2]` (tx3 is batch 2, young, skipped by the filtered replay), then
  step 3 seeds tx3 into the fresh block: `assembler.current == [tx3]`, pending empty.
- `very_bad_builder_test.go` `...PreEmitFillExhaustsPendingAtBoundary`,
  `...BoundaryDrainBadPacksBlockAfterOverflow`, `...BoundaryDrainBadPacksBeforeSequentialFill`
  (`L=1`, feed batch 1, boundary 1, cutoff 1, everything stale): the block structure they
  assert is preserved (step 1 keeps `drainFiller`'s per-block shape), but the open tail
  they expect (`[tx2]`, `[tx5]`, `[tx3]` respectively) is now sealed as one extra `Forced`
  block and `assembler.current` is empty. Update the counts and the tail assertions.

**Unaffected** (verified): `TestVeryBadPerBatchEmission*` and all of `emission_test.go`
(they call `SetPerBatchEmission`), `TestTxnBatchBuilderEmitsPolicyOrder`, every
`Finish`-only test, `builder_sender_order_test.go`, `pending_queue_test.go`, and the
microbench `*PrebuiltExecutor` tests (`L=1`, batch 0, `EndTxnBatch(0)`, `Finish`). The
prebuilt tests get the same tx set with possibly different block boundaries, since stale
pending is now pulled into the open block before the seal rather than after it; they
collect boundary and `Finish` output together and assert only executor equivalence with a
schedule per block, so nothing observes the partition.

**New tests**, in `emission_test.go` unless noted:

- **Age is per tx, not per boundary count** (`L=3`): tx A in batch 1, empty batches 2 and
  3; boundary 3 seals A (cutoff 1). Tx B in batch 4; boundaries 4 and 5 emit nothing;
  boundary 6 seals B. The old counter would flush at 3 and 6 regardless.
- **No stale, no work**: young open block plus young pending across many boundaries;
  `policy.forceEmit == 0`, no output, `policy.pushCalls` unchanged.
- **Young pending survives a stale flush**: stale tx in the open block, young `deferOnce`
  tx in pending; after the boundary the young tx is in the fresh open block, not in the
  forced block.
- **Stale pending that does not fit** (scripted `flushEvery=2`): §5.2 first case, two
  blocks, the second `Forced` and holding the stale tx.
- **Filler per-block shape on stale** (`very_bad_builder_test.go`): stale pending set
  large enough to overflow one block, plus a few young pending entries that are RAW-clean
  against the stale set and mutually independent (distinct write keys, no reads). Assert
  every emitted block is bad-packed first (RAW chain intact, mirroring
  `...BadPacksBlockAfterOverflow`), no young tx appears in any emitted block, and after the
  boundary the fresh open block holds exactly the first young FIFO entry (very_bad admits
  the first tx of an empty block blindly in step 3's refill) while the other young entries
  remain pending.
- **Same-sender stale chain**: sender S with nonces 0 (ready) and 1 (blocked), both
  stale; after the boundary both are in the sealed block in nonce order.
- **End-to-end age invariant** (`builder_test.go`, in-package, drives
  `NewTxnBatchBuilder` + `fakeAssembler` directly, so no hook into
  `ReplayCaptureWithOptions` is needed): a synthetic stream of a few hundred txs over
  ~40 batches using `senderBySeq` for same-sender chains and `metadataBySeq` for
  overlapping keys, run under `sequential_fill`, `cw_baseline` and `very_bad` with `L` in
  `{2, 5, 15}`. The test tracks `D`, the ID of the most recent `EndTxnBatch` that has
  returned; no assertion is made until the first one returns (do not initialize `D = 0`).
  Afterwards, for every tx in every emitted block, whenever it is emitted (`ProcessTx`,
  `EndTxnBatch`, or `Finish`), assert `BatchID + L > D + 1`. Also assert zero
  `senderNonceViolations` per block and that every fed tx is emitted exactly once. No
  existing test drives a cross-worker policy through `fakeAssembler` (they go through
  `ReplayCaptureWithOptions`); nothing prevents it, and `newOfflineAssembler` over a
  `[]CaptureEvent` is the in-package fallback if `fakeAssembler` proves insufficient.
  (There is no capture fixture in the repo; `buildSyntheticCapture` in
  `offline_replay_test.go` is conflict-free and never defers, so it cannot exercise the
  pending path.)

### Step 8: verification

```
go build ./tests/repack/...
go vet ./tests/repack/... ./tests/microbench/...
go test ./tests/repack/...
go test ./tests/microbench/ -run 'Repack|Prebuilt'   # e2e (perBatchEmission) and the prebuilt tests (default strategy, L=1)
```

Then a before/after comparison on a real capture, which is the acceptance test:

```
go run ./tests/repack/offline -capture <dump> -policies sequential_fill,cw_lazyopen75 \
    -workers 4,8 -lookahead-batches 1000 -out before.csv     # old commit
go run ./tests/repack/offline -capture <dump> -policies sequential_fill,cw_lazyopen75 \
    -workers 4,8 -lookahead-batches 1000 -out after.csv      # new commit
```

Expected direction: `forced_block_count` drops sharply (no periodic burst), `packed_blocks`
drops slightly, `avg_packed_utilization` rises. Any `nonceViol > 0` is a bug.

## 7. End result

For `L = 1000` on the rebuild path:

- `ProcessTx` is unchanged.
- `EndTxnBatch(H)` computes `cutoff = H + 1 - 1000`. In the common case nothing is that old
  and it returns immediately. Otherwise it pulls the stale pending txs into the open block,
  seals it, repeats only if a stale tx needed a fresh block, then lets young pending txs
  seed the fresh block.
- `Finish()` drains everything, as today.
- Summary and block outputs are unchanged in shape. `Forced=true` now means "sealed at a
  boundary because a stale tx was in it or needed the room, or at `Finish`", so
  `ForcedBlockCount` measures how often the age bound binds instead of
  `source_blocks / 1000`. Natural emissions triggered inside a boundary flush stay
  `Forced=false`.

Untouched: all policies, `Candidate` / `PackedTx` / `PackedBlock`, the assembler interface,
`perBatchEmission`'s behavior and the microbench e2e path, `capture.go`, the drivers' loops.

## 8. Files touched

| File | Change |
|---|---|
| `pending_queue.go` | `oldestBatch`, `dequeueOlderThan`; `dequeue` becomes a wrapper |
| `pending_queue_test.go` | tests for the above |
| `builder.go` | `openOldestBatch` tracking, `hasStale`, `replayOpts` + `allBatches`, `replayPendingOlderThan`, `flushOlderThan`, `flushTail` removal, comments |
| `emission.go` | `lookaheadEmission` → `maxAgeEmission`; `perBatchEmission.endBatch` call sites switch to `replayOpts` and its `finish` to `drainCurrentAndPending()` (behavior unchanged) |
| `builder_test.go`, `very_bad_builder_test.go`, `emission_test.go` | step 2/3 unit tests (`builder_test.go`), rewritten tests (step 4), new tests (step 7) |
| `offline/main.go` | `forced_block_count` column in CSV and stdout; help text |
| `model.go`, `policy.go`, `summary.go`, `offline_replay.go`, `offline_metrics.go`, `pack/main.go`, `sealprobe/main.go`, `ibp_explore/main.go` | help text / comments only |
| `README.md` | drain section shortened, "Emission and max age" paragraph added |
| `doc/max_age_emission_design.md` | moved to `doc/done/` |

## 9. Decisions (resolved 2026-09-10)

1. **Cutoff is `H + 1 - L`.** A tx from block `B` is sealed before block `B + L` is
   ingested.
2. **Unplaceable stale tx: not a concern.** Every policy widens an empty block for an
   oversized singleton, so a stale tx always fits a fresh block. The error return in
   `flushOlderThan` is only a loop guard; no drop path and no `onDrop` on the rebuild path.
3. **Post-flush refill of young pending: yes.** After sealing, the builder replays pending
   into the fresh block before taking new stream txs, as `ProcessTx` already does after a
   natural emission. Under the default FIFO order the queue is sequence-ordered, so
   earlier-block txs are tried first.
4. **Operating range is `L > 10`, typically 1000 or larger.** The stricter `L = 1`
   behavior noted in §3.1 is a side effect, not a target; no small-`L` baselines matter.

## 10. Implementation notes

Everything in §6 landed as written, with these deviations and additions:

- (Since removed, see the whole-queue replay bullet below.) `replayOpts.maxBatch` had no
  sentinel; the "no filter" value was a named constant `allBatches`, and
  `pendingQueue.dequeue()` was a wrapper over `dequeueOlderThan(math.MaxUint64)`.
- The scripted policy gained a `deferWhileNonEmpty` knob (decline a candidate while the
  block is non-empty, admit it into an empty block), so §5.2's second case has a
  deterministic unit test: `TestMaxAgeEmissionStalePendingDeclinedForcesYoungBlock`.
- The scripted boundary test is named `...BoundaryStalePendingPulledIntoOpenBlock` (not
  "topped off", which this package uses for the filler retry pass); the very_bad top-off
  test became `TestVeryBadBuilderBoundaryTopOffKeepsBlockOpen`, covering both rebuild-path
  modes.
- The end-to-end invariant test runs 48 configurations: four policies (`sequential_fill`,
  `cw_baseline`, `cw_fill21k`, `very_bad`) × `L` in `{2, 5, 15}` × pending order (FIFO,
  gas-desc) × two block shapes. "wide" sizes the block to outlive `L` batches and asserts
  every configuration saw stale boundaries and forced boundary blocks; "tight" sizes it to
  fill in about `L/2` batches and asserts every deferring policy carried pending across a
  boundary; every deferring policy must also have had a stale pending entry at some
  boundary in at least one configuration, so the stale-pending replay ran against each real
  policy. Every synthetic transaction reads and writes a per-sender key, as real
  transactions do through nonce and balance; without it the cross-worker schedulers
  legitimately reorder a sender's transactions within a block and the sender-order check
  fails.
- The test flag style in `sealprobe` and `ibp_explore` is lowercase and unterminated, matching
  their sibling flags; the help text itself is "Maximum number of source blocks a
  transaction may wait before the builder seals it into a block (1 = seal every source
  block)."
- The original barrier was restored afterwards as a selectable mode rather than
  removed: `EmissionMode` (`maxage` default, `lookahead`), `TxnBatchBuilder.SetEmissionMode`,
  `ReplayOptions.Emission`, and an `-emission` flag on `pack`, `offline`, `sealprobe`,
  `ibp_explore` (and `repack.sh --emission`). `lookaheadEmission.endBatch` calls
  `drainLookaheadBoundary`, the Finish drain without its tail seal, so the old
  `flushTail=false` behavior lives under its own name instead of a parameter.
- Aging scope became a third emission mode afterwards. `-emission maxage` (the default,
  `EmissionMaxAge`) ages only deferred transactions: the open block's own transactions
  never trigger a seal, so a block may span more than `L` source blocks while nothing is
  deferred. `-emission maxage-all` (`EmissionMaxAgeAll`) is the behavior this document
  describes, where a transaction from block `B` is always sealed before block `B + L` is
  fed. `flushOlderThan` seals whenever it pulled a stale pending transaction into the
  open block, in either mode (refined below). The `emissionStrategy` hook
  `deferToPending` was renamed `windowClosed`, since it is the per-batch service cap,
  not the "policy declined this candidate" path.
- The flush replays the whole pending queue, not just the stale entries:
  `flushOlderThan` runs `replayPendingOneBlock` (unfiltered, stop after one emission),
  repeating until nothing stale is in scope (seal rule below), so flushed blocks may
  hold transactions from batches later than the cutoff. The batch filter on pending
  replay (`replayOpts.maxBatch`, `pendingQueue.dequeueOlderThan`) was removed as dead
  code; `oldestBatch` remains the staleness probe.
- The open-block age tracker is named `currentBlockOldestBatch` in code, matching the
  code's own term for the block under construction (`ForceEmitCurrent`,
  `assembler.current`); this document calls it `openOldestBatch`.
- Under `maxage` (pending scope) the block a stale pending transaction lands in is not
  force-sealed on that account: `flushOlderThan` exits as soon as `hasStale` is false, so
  force-seals only make room for a declined stale transaction, and the block holding the
  placed ones stays open and keeps filling from later batches. Under `maxage-all` the
  block's own age still forces the seal.
- Still to run: the before/after `offline` comparison, which can now also be done in
  one binary with `-emission lookahead` vs `-emission maxage`. The comparison in §6 step 8 needs a candidate
  capture dump (`pack -candidate-dump`), which was not available on the development
  machine. `forced_block_count` is now in `offline`'s CSV and stdout for that purpose.
