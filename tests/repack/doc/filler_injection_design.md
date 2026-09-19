# Filler Transaction Injection: Topping Off Force-Emitted Blocks From A Filler Source

Status: **implemented** (`filler.go`: `FillerSource`, `Filler`,
`fillFromSource`; `builder.go`: `SetFillerSource` and the force-emit hook;
`summary.go`; tests in `filler_test.go`). This is part 2 of the filler work:
given a source of candidate filler transactions, put them into the repacked
chain. The builder consumes fillers through the `FillerSource` interface and
holds no pool of its own; what implements the interface, and where its fillers
come from (part 1, currently planned as replicas of on-chain transactions), is
out of scope here and is discussed in `filler_generation_design.md`. Until
part 1 lands, nothing wires a source into `pack`.

(An earlier revision kept the pool inside the builder as a second
`pendingQueue`, fed by an `AddFiller` method and a `-filler-file` flag. That
was pulled back: fillers are deliberately not made explicit in the builder
before the pool-construction design is settled.)

## Problem

The packer only sees transactions that reached the production chain, a small
and biased slice of what a real block builder draws from its mempool. When the
builder has to force-emit a block, the transactions it has on hand often cannot
use the remaining room, mostly because they conflict with what is already in
the block. The result is under-filled blocks: in the full `cross_worker` runs
more than half of the blocks at W=12/16 were force-emitted, at utilization 0.14
to 0.17 (`premature_seal_investigation.md`). Re-executing them measures the
executors on partly empty schedules.

A filler source stands in for the rest of the mempool: before a block is
force-emitted, the builder pulls transactions from the source and offers them to
the block.

## Assumptions

- A source of filler transactions exists and is attached to the builder. Each
  filler is a signed transaction that executes under the repack account-check bypass
  (`repackflags.SkipRepackAccountChecks`), which both the packer's speculative
  executor (`executor.go`) and `reexecute -repacked` already set. Balance and
  nonce validity, sender funding and contract setup are therefore not this
  design's concern.
- Every offer of a filler is a speculative EVM execution, and a fill may walk
  everything the source has. Keeping that affordable is a matter of which
  transactions the source holds, and in what order it hands them out, which is
  part 1's decision. The builder offers what the source gives and adds no
  budget or pre-filter of its own.
- Fillers are ordinary transactions to everything downstream. They are
  speculatively executed against the live repacked state, placed by the policy,
  committed, and appear in the emitted block and its prebuilt schedule like any
  other transaction. The re-executor needs no change, subject to the one
  block-level rule in "No duplicate hashes in a block" below.

## Design

### One hook: inside the builder's force-emit

Every `ForceEmitCurrent` call goes through `forceEmitCurrentBlock`. Its callers
are the max-age flush (`flushOlderThan`), the lookahead barrier for non-filler
policies (`drainLookaheadBoundary`), both `Finish` drains, and the microbench's
per-batch strategy. That function gains a fill step:

```go
func (b *TxnBatchBuilder) forceEmitCurrentBlock() (*EmittedBlock, error) {
    if filled, err := b.fillFromSource(); err != nil || filled != nil {
        return filled, err // the policy sealed the block during the fill: it is full
    }
    block, schedule, err := b.policy.ForceEmitCurrent()
    if err != nil {
        return nil, err
    }
    return b.emitPackedBlock(block, schedule, true /*forced*/)
}
```

Callers are unaffected. Their contract is "the open block is sealed and a fresh
one is open; the sealed block is returned, or nil if it was empty", and that
holds whichever branch seals it. Their loops are driven by `b.pending.len()` and
`hasStale`. Fillers never touch `b.pending`. `hasStale` also reads
`currentBlockOldestBatch` under `maxage-all`, which a filler include leaves
unchanged (its batch ID is the `math.MaxUint64` sentinel) and which is reset
when the block is sealed later in the same call. So every termination argument
stands.

Two consequences of hooking exactly here:

- **The fill adds no pending replay.** It runs wherever today's code force-emits
  and changes nothing before that point. Real transactions keep their priority
  in the sense that already holds today: every ready pending entry was offered
  to this same block earlier, when it arrived or when the block opened, and was
  declined. The fill does not re-offer them. (With `GapDeferFrac` configs a
  pending entry declined earlier could have become admissible as the block
  grew; the fill does not recover that either.)
- **Paths that do not force-emit do not fill.** For `PendingBeforeEmitFiller`
  policies the lookahead barrier runs `drainFillerPending`, which never
  force-emits, so `very_bad` gets no fillers at a barrier. Under per-batch
  emission a window whose block was already emitted by the pre-emit top-off is
  not force-emitted and not filled. Both are consistent with the scope below:
  only blocks the builder force-seals are topped off.

### The fill pulls from a `FillerSource`

```go
type Filler struct {
    Tx     *types.Transaction
    Sender common.Address
    // sequence, hasSequence: unexported, stamped by the builder on first offer
}

type FillerSource interface {
    Next() (Filler, bool) // next filler to offer, or false: nothing more for this block
    Placed(Filler)        // committed into the block; consumed
    Declined(Filler)      // not placed (or not offered) this block; keep for a later one
}

func (b *TxnBatchBuilder) SetFillerSource(source FillerSource) // nil disables filling
```

The builder holds a `FillerSource` and nothing else: no queue, no pool. The fill
is a loop in `fillFromSource`:

```go
func (b *TxnBatchBuilder) fillFromSource() (*EmittedBlock, error) {
    if b.fillers == nil || b.currentBlockOldestBatch == math.MaxUint64 {
        return nil, nil // no source, or the open block is empty: never build filler-only blocks
    }
    var sealed *EmittedBlock
    var leftover []Filler
    for sealed == nil {
        filler, ok := b.fillers.Next()
        if !ok { break }
        handed out twice in this fill    -> error (source contract violation)
        stamp a sequence on first offer
        skipFiller (dup hash)            -> leftover, continue
        observe under the fillerBatchID sentinel; mark it a filler; sender check
        push (RetryPushCandidate for PendingBeforeEmitFiller policies)
        included                         -> Placed
        block emitted                    -> leftover, sealed = block
        declined                         -> leftover
    }
    for each leftover: Declined
    if sealed != nil { sealed.Forced = true }
    return sealed, nil
}
```

`currentBlockOldestBatch` is a reliable emptiness signal: it is written only
when a candidate is included and reset only when a non-empty block is emitted.

A filler goes through exactly the path a deferred transaction does:
`observeCandidate` (speculative execution against the current state), then
`pushCandidate`, with one of three outcomes:

| outcome | meaning | action |
|---|---|---|
| included | the policy placed it | commit it, `Placed`: it is consumed |
| declined | it does not fit this block (conflict floor or size) | set aside, `Declined` after the fill: it stays with the source for a later block |
| block emitted | the policy judged the block full and sealed it | `Declined` after the fill for the filler that triggered it, stop |

These match the policy contract `pushCandidate` enforces (an emitted block and
an included candidate are mutually exclusive). The fill stops on the first
emission or when `Next` reports nothing more. These are the two stop
conditions: the block is full, or the source is exhausted.

What the interface fixes, and what it leaves to the source:

- **Single offer per block.** Declined and skipped fillers are reported to the
  source only after the fill, so a source that honors "outstanding" cannot hand
  them back to the same block; the builder checks it anyway (a filler handed
  out twice in one fill fails the run, before it is stamped or observed).
  Fillers are told apart by `*types.Transaction` identity, so a source must
  give every filler its own object; replicas of one on-chain transaction each
  need their own decode or copy. Within a block, floors only rise and free
  space only shrinks, so a filler declined once is not admitted later, with two
  exceptions knowingly
  forgone: a `GapDeferFrac` decline can become admissible after later
  placements on the same lane, and a validation no-fit can disappear once
  another filler takes the execution slot it was tied to (rare with the run
  script's `ValSameWorkerPreferred`).
- **Per-sender order** is the source's job. A filler handed out by `Next` is
  outstanding until `Placed` or `Declined` returns it, and the source must not
  hand out a sender's later filler while an earlier one is outstanding or
  still unplaced. Because declines come back
  only after the fill, this also means a stuck filler's same-sender siblings
  wait for the next block, while a placed filler's sibling can follow it into
  the same block.
- **Offer order** is the source's job too. The builder pulls in whatever order
  `Next` yields.
- **Stops after an emission** and does not touch the fresh block. The fresh
  block fills from pending and the stream first; it meets fillers only when it
  is force-emitted in turn.
- **Separate from pending.** Fillers never enter `b.pending`. A filler that is
  never placed must not hold back a real sender's transactions through the
  per-sender rule, must not count toward `pending.len()` (which drives the
  drain loops), and must not be aged or dropped: the pending clause of
  `hasStale` and the per-batch TTL eviction read `b.pending` only. The source
  is never consulted outside a fill.
- **Entry point for `PendingBeforeEmitFiller` policies.** Fillers are offered
  through `RetryPushCandidate` only. The existing pre-emit pending top-off is
  two-phase (first-pass, then retry); the fill skips the first phase on purpose,
  because `very_bad`'s first-pass rule prefers conflicting candidates and would
  decline low-conflict fillers. Filling `very_bad` by gas fit raises its IBP,
  which is intended: the fillers model independent mempool transactions.

### No duplicate hashes in a block

If the pool holds replicas of on-chain transactions, a replica is the same
signed bytes as its original and has the same hash. Two transactions with one
hash in one block break the serial re-executor: `StateProcessor` keys logs by
`tx.Hash()` (`SetTxContext` / `GetLogs`), so the second occurrence's receipt
gets both transactions' logs and the receipt root no longer matches the one the
packer computed per transaction. The parallel executors keep logs per
transaction state and are unaffected, but the serial config is the baseline.

The source cannot guarantee this, since it does not know which block an original
lands in. The builder enforces it: it keeps the set of transaction hashes in
the open block (added on include, cleared on emit), and the fill treats a
filler whose hash is in the set as declined without observing it. Stream
transactions need no check: nothing is pushed into a block after its fill, so
only a filler can arrive second.

The same hash in different blocks is harmless to execution.

### "Full" is the policy's own seal

The policies already say when a block is full: they seal when a candidate
cannot be hosted. How each behaves under a fill:

- **`sequential_fill`** seals when `tx.Gas()` exceeds the remaining gas, and has
  no decline path. A fill ends at the first filler that does not fit, or with
  the pool.
- **`very_bad`** (through `RetryPushCandidate`) behaves the same: it places the
  filler or seals, never declines.
- **`CrossWorkerTunablePolicy`** (all `cw_*` configs). Marks (`isFull`) are
  written only by a no-fit and read only by the seal test; placement
  (`chooseExecWorker`, `findGap`) ignores them and scans every gap. So fillers
  still land in interior holes, top room and untouched lanes. A floor-free
  filler whose execution fits nowhere marks every queue and seals at once.
  Other declines leave the block open, unless their marks complete the union,
  and the fill walks on. Any no-fit, execution or validation, marks the queues
  whose frontier is at or above the filler's conflict floor and that cannot
  host its execution reservation anywhere (the test probes from gas zero, not
  from the floor); a validation no-fit therefore never marks the lane it chose
  for execution. A `GapDeferFrac` decline and the probe order gate mark
  nothing. Marks are sticky and accumulate with those left by stream
  candidates before the fill, and the seal fires when their union covers all
  queues.
  - *`ExecLazyOpen` (`cw_lazyopen75`, the run script's policy).* Fillers take
    opened lanes first and open a reserve lane only when no opened lane fits;
    after that it is an ordinary lane. An empty lane can never be marked,
    because the execution of any offered filler fits one, so the block cannot
    seal until every reserve lane has been opened. Fills under this policy will therefore often
    end by exhausting the pool.
  - *Probe configs (`MarkFullProbeGas > 0`).* A large no-fit is declined and
    recorded in the taint sets instead of sealing. The taint never outlives the
    block (the block is sealed in the same call and `resetCurrent` clears it),
    but it limits the fill: a filler that conflicts with a transaction the
    block already deferred (or, in sender mode, shares its sender) is declined
    by the order gate unseen, and a declined filler taints later conflicting
    fillers in the same fill. These configs are not used by the run script.
- **`conflict_aware`** uses per-queue watermarks with no interior backfill, and
  its placement does skip marked queues for non-conflicting candidates. A
  non-conflicting filler that does not fit marks all queues and seals; a
  conflicting one marks only its pinned queue and is declined, unless that was
  the last unmarked queue, in which case the block seals. Fillers land only
  above the watermarks.

A block sealed during the fill is recorded as `Forced = true` (set by
`fillFromSource`, above): the seal was initiated by the builder, and
`forced_block_count` keeps measuring how often the boundary binds. Whether the
block ended up full is visible from its utilization and its filler columns.

### Filler identity

A filler is offered as a `pendingEntry` built on the spot from the `Filler`:

- `sequence`: stamped by the builder, from its shared counter, on the filler's
  first offer, and carried in the `Filler`'s unexported fields from then on. A
  source must hand back to `Next` the value it received from `Declined`, so the
  sequence is stable across offers. It must be unique (speculative-state id,
  sort tie-breaks); nothing assumes sequences are dense, so stream sequences in
  a capture may have gaps. A filler's sequence says nothing about stream order.
- `batchID`: the `fillerBatchID` sentinel, `math.MaxUint64`, the pending
  queue's own "empty" value. A filler has no source batch, and the builder
  keeps no "current batch" state to lend it one. The sentinel can never lower
  `currentBlockOldestBatch` or read as stale, and it reaches nothing that
  expects a real batch: fillers are neither captured nor tx-logged.
- `sourceIndex` and `arrivalHeight` are left zero: they exist only for the tx
  log, which skips fillers. The builder marks the candidate as a filler when it
  observes it (an unexported field read through `Candidate.IsFiller()`), and
  the mark survives into the emitted block because every shipped policy copies
  the whole candidate into its `PackedTx` (the `scriptedPolicy` test double
  does too; see Testing).

Fillers are never captured (`observeCandidate` with `firstObservation = false`).

### Source API

`SetFillerSource` attaches the source; it may be called any time before the
first force-emit that should fill. The fill is enabled by the source being
non-nil. The source decides what it holds and in what order; the builder only
pulls and reports outcomes.

The caller recovers each filler's sender, in `pack` with
`types.LatestSigner(chainConfig)`, which agrees with the executor's per-header
signer for every transaction type it accepts. The sender travels in the
`Filler` so the EVM-free replay, whose senders are synthetic, can supply its
own. The builder checks `candidate.Sender == filler.Sender` on every
observation (a `Filler` carries no "observed before" state) and fails the run
on a mismatch.

The builder applies no gas rule to fillers: whether one fits is the policy's
decision, exactly as for a stream transaction, and the builder stays out of it.
Two consequences a source author should know:

- **A filler can widen the block.** The cross-worker and `conflict_aware`
  policies admit a candidate larger than the per-worker limit by raising the
  queue limit to `tx.Gas() + 1 + validationGasPerTx`, on a non-empty block too
  (unless `DeferOversizedSingleton` is set), and `pushCandidate` then widens
  the header to match. A filler gets the same treatment. If the experiment
  wants fillers to use leftover room only, the source must not offer fillers
  larger than the per-worker limit.
- **An unplaceable filler is re-offered at every forced block.** The
  single-lane policies seal a non-empty block on the first candidate that
  exceeds its remaining gas, so an oversized filler at the head of the source
  seals every forced block at its first offer and places nothing. Under the
  multi-lane policies a filler whose scheduler gas (known only after
  observation, and possibly above `tx.Gas()`) cannot fit any lane is declined
  at every fill, costing one speculative execution each time and holding back
  its sender's later fillers. The builder does not detect either case; the
  source decides what it keeps offering.

## Outputs

Fillers are separable **per block**, not per transaction: no persisted artifact
says which transactions in a block are fillers (with replicas, not even the
hash does). Tools that read the block DB directly (`verify_nonce`, `critpath`,
`txstats`) see fillers as ordinary transactions; `verify_nonce` in particular
will report replicas as nonce violations.

- `Candidate.IsFiller()` on each packed transaction, in memory.
- `summary.json`: `packed_filler_tx_count`; `packed_filler_gas` in scheduler gas
  (`Metadata.EffectiveGas`), the unit of `packed_total_gas`, so stream plus
  filler equals total in that unit; and `average_stream_utilization`. Per block,
  stream utilization is `(block.GasUsed() - sum of filler receipt gas) /
  (packed.GasLimit * workers)`. The fallback is all-or-nothing per block: if
  there is no block (today's only fallback case) or any filler in it lacks a
  receipt, the whole numerator is computed in scheduler gas, packed gas minus
  filler scheduler gas. Units are never mixed, so the subtraction cannot wrap.
  It is averaged over all packed blocks, like `average_packed_utilization`,
  which stays the total. The total is what the executor sees; the stream figure is
  the packing quality of the real workload.
- `ibp.csv`: `filler_tx_count`, `filler_gas` (scheduler gas, the unit of
  `total_gas`) and `stream_utilization`, appended after `forced`. Every consumer
  reads columns by name, so appending is safe. The analysis scripts pair
  `ibp.csv` rows with re-execution timing rows by position (one row per emitted
  block, in order), so these columns let them split any per-block metric by
  filler share. Two cautions for analysis: the `--voluntary-only` / `forced == 0`
  filters discard exactly the blocks fillers repair, so filler runs must be
  analysed without them or split on `filler_tx_count > 0`; and IBP columns stay
  total, since fillers are not guaranteed conflict-free (that is part 1's
  property) and may sit on the longest chain.
- `txlog.csv`: fillers are **not** logged. The tx log records where each source
  transaction went, and a filler has no source block or index. The skip is in
  `SummaryBuilder.ObserveEmittedBlock`'s loop. The file keeps exactly one row
  per source transaction, so its row count equals `packed_tx_count` minus
  `packed_filler_tx_count`. A worker's timeline reconstructed from the tx log
  alone will show filler slots as gaps.
- A debug log line per fill: offers, placed, declined, skipped, sealed.

## Configuration

None yet. `pack` does not wire a source; doing so is part 1's job, together
with whatever format or generator the source is built from. With no source,
emitted blocks, schedules, `txlog.csv` and every existing `summary.json` /
`ibp.csv` value are identical to before; the two files carry filler count and
gas fields that are zero, and stream utilization fields equal to the total
ones. The microbench shares the builder, so its blocks are unchanged too; it
builds its `IBPRecord`s by hand, so that literal must set the stream
utilization to the utilization.

When a source is wired in, `pack` must reject `-candidate-dump` together with
it. Fillers change the live state, so later stream transactions would be
captured against filler-modified state, and an offline replay of that capture
would be validated against a summary that includes fillers. The re-execution
and analysis scripts parse `<layout>-<workers>[-batch-N]` output directory
names, so a filler run should go to its own `--output` root rather than a
suffixed directory.

## Invariants

1. Fillers are offered only to a non-empty block inside the builder's
   force-emit, and the fill adds no pending replay.
2. A filler never enters the pending queue, is never captured, aged,
   TTL-evicted or written to the tx log. It is consumed only by being placed;
   everything else goes back to the source after the fill.
3. The fill never touches the fresh block opened by a seal.
4. No emitted block contains two transactions with the same hash.
5. A filler uses no more of a block than a stream transaction of the same size
   could (it can widen the block only where a stream transaction would; see
   "Source API"), so header validity is unchanged. The header gas limit is the ACP-176 maximum capacity,
   and the re-executor checks gas used against capacity after the elapsed time.
   Repacked blocks are 1200 s apart (`defaultRepackedBlockGapSeconds`), which is
   `acp176.TimeToFillCapacity`, so capacity is back within rounding of its
   maximum before every block whatever the parent consumed (exact under
   Fortuna, short by under 2.4M gas on the Granite millisecond path), and the
   minimum maximum capacity (2.4e9) is far above workers times the per-worker
   limit. Runs of consecutive full blocks
   already occur today during pending drains. This depends on that gap constant;
   a violation would fail the pack run at block assembly rather than produce an
   unverifiable block DB.
6. With no source, builder behavior is identical to before (see Configuration
   for the exact statement about outputs).
7. The source is consulted only inside a fill, and every filler `Next` hands
   out is returned by exactly one of `Placed` or `Declined` before
   the fill returns (an observation error, a policy error, or a source handing
   a filler out twice in one fill aborts the run instead, with the fill's
   outstanding fillers unreturned).

## Scope: Forced Seals Only

Blocks the policy seals by itself inside `PushCandidate` are not topped off,
by decision. Such a block is full by the policy's own judgment; the interior
holes it may still hold at high W are a property of the packing policy that
the experiment wants to keep visible, not something a larger mempool would
change. Fillers address only the blocks the builder had to seal early.

## Offline Replay

Not part of this work; the fill is `pack`-only. For later: the EVM-free replay
looks metadata up by the hash of a synthetic transaction built from a capture
record's `(Sequence, GasLimit)`, and uses a synthetic sender derived from
`SenderHash`. Part 1 would have to supply a source whose fillers carry
`CandidateRecord`s, and the offline builder would have to stamp their
sequences disjointly from the stream's. `senderNonceViolations` would have to
skip fillers, since a replica's sequence is unrelated to its original's. The
cross-worker seal debug event for a fill-sealed block carries a filler's
sequence, which `seal_analysis.go` must not read as a stream candidate.

## Implementation Notes

Comments and docs that need a sentence about the fill: `EmittedBlock.Forced`,
the `replayPending` doc comment, `flushOlderThan`'s termination note ("nothing
joins the un-emitted set during the flush" stays true: fillers join the block
only in the call that seals it), the sequence counter comments in `builder.go`
and `model.go`, and the README's emission section. The microbench's hand-built
`IBPRecord` literal (`repack_e2e_test.go`) must set the new stream utilization
field.

## Testing

The test doubles: `scriptedPolicy` keeps and returns whole candidates, so
`BatchID` and the filler mark survive into the emitted block. `fakeAssembler` records
the batch ID it is handed on each observation and accepts a per-transaction
sender override (`senderByTx`), since a filler has no sequence until its first
offer. `fakeFillerSource` (in `filler_test.go`) is the compliant
`FillerSource` implementation: fillers in add order, one outstanding filler per
sender, a declined filler back in its add position, identified by transaction
pointer. `repeatingFillerSource` is the non-compliant one: it re-hands the same
unstamped filler forever.
Replica tests must not identify a transaction by hash or nonce, which a
replica shares with its original. A test predicts a filler's sequence from the
stream transactions fed before the fill (after `s0`, the first filler offered
is `s0+1`).

Builder tests with the fake assembler and scripted policy:

- a forced seal runs the fill and adds no pending replay; placed fillers are
  consumed, declined ones go back with their sequence and are offered to the
  next forced block;
- a policy emission during the fill returns that block as the forced block with
  `Forced = true`, hands the triggering filler back first in line, pulls nothing
  more, and leaves the fresh block empty;
- an empty open block is not filled and the source is not asked; no source
  changes nothing;
- fillers never appear in `b.pending`, the capture or the tx log, carry the
  `fillerBatchID` sentinel, and do not trip `hasStale` under `maxage-all`; per-batch TTL
  eviction never drops a filler;
- a declined filler's same-sender sibling is not offered to the same block
  (declines are reported only after the fill), a placed filler's sibling
  follows it into the block, and a stuck filler never blocks a stream
  transaction from the same sender;
- a filler whose hash is already in the open block is skipped and goes back to
  the source; it is placed into a later block;
- the builder applies no gas rule: an oversized filler is observed and
  offered, a policy that admits it widens the block as for a stream
  transaction, and a policy that cannot host it seals or declines and the
  filler goes back to the source; a sender mismatch fails the run; a source
  that hands a filler out twice in one fill fails the run before the repeat is
  observed or stamped;
- force-emit paths fill: max-age flush, lookahead barrier with a non-filler
  policy, both `Finish` drains, per-batch emission. `very_bad` fills through
  `RetryPushCandidate` at `Finish` and gets no fill at a lookahead barrier.

`SummaryBuilder` test with filler candidates: `packed_filler_gas` equals the sum
of scheduler gas over filler candidates, the stream utilization value on both
the receipt path and the all-scheduler-gas fallback (including a block whose
fillers lack receipts), the tx log row-count identity, and `ibp.csv` filler
columns summing to the summary.

Cross-worker: a block force-emitted with interior holes receives fillers into
them, and a floor-free filler that fits nowhere seals it; under `ExecLazyOpen`
fillers open reserve lanes before the block can seal.

End to end (once a source is wired into `pack`): pack a window with a source
that holds replicas of stream transactions, re-execute with the serial, prebuilt and algorithmic executors,
and `Verify` passes, including over a run of consecutive filled forced blocks.
A no-source `pack` fixture and the microbench produce the same blocks as before.

## Open Questions For Part 1

- If fillers replicate on-chain transactions, a replica shares its sender and
  state accesses with the original. The builder keeps a replica out of any block
  that already holds the same hash, and the source's separation from pending
  keeps it from blocking the original. Whether a replica may be placed in an
  earlier block than its original is a source rule.
- Pool size and order. A fill costs one execution per offer. For
  `sequential_fill`, `very_bad`, and floor-free fillers under the cross-worker
  policies, the first filler that fits nowhere seals the block, so a large
  filler early in the pool ends a fill that smaller ones could have continued.
  The filler that triggered a seal goes back to the source; a source that
  keeps it first in line makes it the first offer of the next fill too, where
  it can seal that block before any filler is placed.
- Conflict structure of the pool, which decides how much the cross-worker
  floors and (for probe configs) the taint gate decline.
- Pool lifetime: fixed up front, or refreshed as the stream advances so
  replicas stay plausible against current state.
- Whether a filler that reverts (status 0) still counts as useful fill.
