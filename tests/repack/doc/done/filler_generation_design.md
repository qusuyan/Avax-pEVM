# Filler Transaction Generation: Replicas Of The Stream At A Tunable Rate

Status: **implemented** (2026-09-19, count control added 2026-09-20; `replica_filler_source.go`: `ReplicaFillerSource`,
`BlockRangeReader`, `FillerControl`, `FillerSourceStats`,
`FillerExhaustionTracker`; `pack` flags `-filler-control` / `-filler-p` /
`-filler-seed`; `repack.sh --filler-control` / `--filler-p`; tests in
`replica_filler_source_test.go`). Part 1 of the filler work: what the fillers
are and where the builder's `FillerSource` gets them. Part 2, how the
builder places them, is implemented and described in
`filler_injection_design.md`; this document only has to produce a
`FillerSource` (`filler.go`: `Next` / `Placed` / `Declined`).

An earlier draft of this document generated synthetic fillers from seeded keys
against a purpose-built contract. It is superseded: fillers are now replicas of
the input stream itself, which gives the real gas, access-set and cost
distribution for free. What carried over: fillers must cost like real
transactions, and a run must be reproducible from its parameters.

## Goal

The packer sees only the transactions that reached the chain, a small and
biased slice of a real mempool. When it force-emits a block, the fill wants
more candidates that look like real traffic. The cheapest faithful stand-in for
"more of the same traffic" is the traffic itself: fillers are replicas of the
transactions in the same input block range the packer is streaming, made
available at a tunable rate.

The rate is one knob, a finite float `p >= 0`, read as the number of fillers
the source can supply per stream transaction: `p = 0.5` makes about half the
stream available again as fillers, `p = 2` makes every transaction available
twice, `p = 2.5` every transaction twice and about half of them a third time.
`p = 0` means no source is attached. `p` is a supply cap, not the amount of
fill: how much of the supply is used is decided by the builder's demand (see
"Supply and demand" below).

## Two controls on `p` (added 2026-09-20)

The ratio control below was tried first and turned out ineffective: sweeps at
`p = 0.4` and `p = 2.0` placed about the same number of fillers, because
declined fillers consume supply and some blocks decline most of what they are
offered. So `p`'s meaning is now selected on the command line
(`-filler-control`, `repack.sh -m`), with the same source and the same
parameter:

- **`ratio`** (the original design, described in the rest of this
  document): `p` is the supply as a multiple of the stream, thinned passes,
  declines consume supply, exhaustion when the range runs dry.
- **`count`**: `p` is an integer cap on *placed* fillers. The source cycles
  through the range as often as needed, every transaction offered (no draws,
  so the seed is unused), and hands out nothing once `p` fillers have been
  placed; declines do not consume the cap. `Exhausted` means the cap was
  reached. Because the range never runs dry, a fill in which the policy
  declines everything would otherwise cycle forever; the source ends such a
  fill (`Next` returns `false` for that fill only, counted in
  `starved_fills`) when a whole pass has been handed out with no `Placed` or
  `Declined` in between, which the walk counter detects exactly (`walk >=
  hand-outs in the pass` at the pass end). The builder's `Declined` burst
  then resets the walk, and the next fill opens a fresh pass. So the
  "`false` means nothing more, ever" convention of ratio control is relaxed
  under count control to "nothing more for this fill, or ever once the cap
  is reached"; the builder needs no change, it force-emits either way. An
  empty range exhausts the source at once, since the cap can never be
  reached. Total work is bounded: every barren stretch inside a fill, after
  the fill's start or after a placement, is under two passes, so hand-outs
  are at most about `(fills + p) * 2N`.

Everything else in this document (the cursor, one object per filler,
per-sender order, sender recovery, error surfacing, the reader, the outputs)
applies to both controls. `summary.json`'s `filler_source` object carries
`control` and `p` instead of `ratio`, plus `starved_fills`. The run script's
output roots are `<output>/filler-<control>-<p>/`.

## The source

`ReplicaFillerSource` (new file `replica_filler_source.go`) implements
`FillerSource`. It reads the same block range as the packer, independently,
from the same LevelDB, and walks it as a forward cursor.

### Semantics

State: the block range `[start, end]`, a block reader for it, the cursor (the
current pass's block channel, the current block's transactions, and the index
of the next transaction), the configured rate `p`, the remaining rate
`remaining` (initially `p`), a seeded RNG, an `exhausted` flag, an error slot,
and counters.

`Next`:

1. If exhausted (or stopped by an error), return `false`.
2. If the cursor is past the last transaction of the range: if `remaining >
   1`, set `remaining = remaining - 1`, open a fresh pass over the range from
   `start` (a new call to the block reader), and continue at 2; otherwise set
   exhausted and return `false`. Blocks with no transactions are stepped
   over.
3. Take the next transaction and advance the cursor past it.
4. If `remaining >= 1`, or the RNG draws `u < remaining` (`u` uniform in
   `[0, 1)`), build a `Filler` from it and return it. Otherwise go to 2.

A missed draw does not end the fill: `Next` keeps walking until a draw
succeeds or the range is exhausted, so `false` from `Next` means "the source
has nothing more, ever" and nothing else. This is a deliberate reading of
"return the current transaction with probability `p`". The other reading, one
draw per call with `false` on a miss, would end fills at random (the builder
treats `false` as "source dry" and seals) and make the number of fillers
depend on the builder's pull pattern instead of on `p`.

`Placed` and `Declined` only update counters (including the walk counter, see
"Speculative execution cost"). The source never re-offers: a declined
filler is skipped for good, exactly as a transaction the RNG skipped. There is
no pending queue in the source, by decision; a replica that did not fit one
forced block is not worth carrying to the next, since the stream has plenty
more.

Consequences of the definition:

- Each transaction in the range is drawn at most once per pass, so the source
  can supply an expected `p` times the number of transactions in the range
  over the run, in `ceil(p)` passes (a whole pass while `remaining >= 1`, a
  thinned last pass for the fraction; `p = 1` is one full pass and then
  exhaustion, since the restart test is strict). The run uses that supply only
  if the builder pulls the source dry.
- With `p <= 1` there is exactly one pass and no restart.
- A pass that is still open when the packer finishes is simply abandoned, as
  is the pass in progress when count control reaches its cap.

### Contract points (see `FillerSource` in `filler.go`)

- **One object per filler.** Within a pass each transaction object is handed
  out at most once, and each pass decodes its blocks afresh, so a transaction
  replicated in two passes is two distinct `*types.Transaction` objects. This
  matters for the builder's double-offer check, which keys on object
  identity: the second pass can start inside the same fill in which the first
  pass's last filler was declined, and the two copies must not be the same
  object. The requirement therefore sits on the block reader, not only on the
  source: **each call to the reader must yield fresh transaction objects**.
  The LevelDB reader does (a fresh RLP decode per pass); a test reader must
  re-decode from RLP bytes on every call rather than replay one slice of
  pointers. The source never caches decoded blocks across passes.
- **Outstanding rule.** Trivially satisfied: nothing is ever handed out twice.
- **`Declined` is a discard here.** The `FillerSource` contract's compliant
  default is that a declined filler stays with the source for a later block;
  that is a default, not a requirement, and this source drops it. The
  `Declined` clause in `filler.go` reads: "Declined: the policy did not place
  it in this block (it declined it, or sealed the block on it), or the builder
  never offered it because its hash was already in the block. It is returned
  to the source, which decides whether to offer it to a later block or drop
  it. The builder reports declines only after the fill, so a declined filler
  is not re-offered to the same block." The two other `filler.go` comments
  that assumed re-offering were adjusted with it (`skipFiller`'s last
  sentence, and the `Filler` type's sequence rule, which now holds "if the
  source offers it again"), and `filler_injection_design.md`'s interface
  listing and outcome table note the keep-or-drop choice.
- **Per-sender order is deliberately not kept.** A replica shares its sender
  and nonce with its original, which has already been included, so nonce order
  among replicas is meaningless: they execute only under the repack
  account-check bypass (`repackflags.SkipRepackAccountChecks`), which both the
  packer's speculative executor and `reexecute -repacked` set, and
  `verify_nonce` will report them. Same-sender replicas in one block still
  conflict on the sender account, so the policy orders them anyway. The
  per-sender paragraph in `filler.go` is amended to: "Per-sender order is the
  source's responsibility, and only matters to a source whose fillers need
  nonce validity: such a source must not hand out a sender's later filler
  while an earlier one from that sender is outstanding or still unplaced, so
  that the sender's fillers are committed in nonce order. A source whose
  fillers execute only under the repack account-check bypass and whose nonces
  are already spent (replicas of on-chain transactions) may ignore this; the
  builder enforces nothing here." `fakeFillerSource` and
  `TestFillPreservesPerSenderOrder` stay as the compliant-source example.
- **Sender.** Recovered with `types.LatestSigner(chainConfig)` for each
  transaction as it is offered (one `ecrecover` per offered filler, not per
  scanned transaction). It agrees with the executor's per-header
  `types.MakeSigner` for every transaction type in the corpus (blob
  transactions cannot predate Cancun), so the builder's sender check never
  trips; the executor reuses the cached recovery only when the two signer
  types coincide, otherwise it recovers again, which is a cost, not a
  correctness issue. A recovery failure is a defect in the input and fails
  the run, as an observation error does.

### Supply and demand

The source is pulled only inside fills, i.e. at forced blocks, and a fill
pulls until the policy seals the block or the source runs dry. So the number
of fillers a run consumes is bounded by the free space in its forced blocks
and by `p`, not set by `p` alone. A rough estimate: with a fraction `f` of blocks forced
at utilization `u`, forced blocks want about `f (1 - u)` block-capacities of
fill per block while the stream supplies about `f u + (1 - f)` per block, so
the demand is `f (1 - u) / (f u + 1 - f)` times the stream. For the runs this
work targets (`filler_injection_design.md`: more than half the blocks forced
at utilization 0.14 to 0.17 at W=12/16) that is at least `0.74` times the
stream in gas (`f = 0.5`; `f = 0.6` already gives `1.0`), and the true
consumption is higher: the estimate takes non-forced blocks as full, counts
placed gas only (declines and duplicate-hash skips consume supply too), and
uses `f` and `u` measured without fillers. Treat it as a floor on the `p`
needed and confirm with `exhausted` in the summary. Under `repack.sh`'s
default (`lookahead`, batch 1000) forced blocks are far rarer and the demand
much smaller.

Two consequences:

- **The cursor overtakes the stream at the target configurations.** In the
  first pass the cursor's position is the number of transactions it has
  scanned, about the number of fillers pulled divided by `min(p, 1)`. It
  trails the stream only while demand is below `min(p, 1)` times the stream:
  `p` above 1 adds passes, it does not slow the cursor. At demand `0.74` and
  `p < 0.74`, the cursor runs ahead of the stream, and the source goes dry
  around `p / 0.74` of the way through the range; the tail of the run is then
  packed without fillers. That is a bias, not a corner case: early forced
  blocks are filled and late ones are not. Choose `p` above the demand
  estimate if the whole run should be filled, and read `exhausted` and
  `exhausted_at_source_height` in `summary.json` to see whether and where the
  supply ran out.
- **A replica can run ahead of its original.** When the cursor is past the
  stream, a filler is a replica of a transaction the chain has not executed
  yet, run against earlier state than its original: a contract it calls may
  not exist, a balance may be short, a swap may fail its slippage check. Such
  a filler reverts (status 0) but the block stays valid, and it still fills
  gas and does real EVM work. Worse, it can change the original's outcome
  when the original arrives later (a contract creation collides with the
  address the replica already created, a one-shot action is already taken),
  so the stream measurement itself is perturbed. This is the "replica placed
  in an earlier block than its original" question the injection doc raised.
  Accepted for now; clamping the cursor so it never runs ahead of the
  stream is a follow-up, not part of this design.

### Reading blocks

The source reuses `CreateDecodedBlockChanFromLevelDB` (`block_reader.go`)
through a factory it is constructed with:

```go
// BlockRangeReader opens one pass over the block range. Every call must
// yield fresh *types.Transaction objects (see "One object per filler").
type BlockRangeReader func() (<-chan DecodedBlockResult, error)
```

`pack` passes a closure over its `-block-dir`, its `startBlock` (derived from
the VM's last accepted block, not a flag) and `-end-block`, and `-chan-size`;
each pass calls the factory once. This keeps the source lazy (a pass buffers at
most `chan-size` raw blocks and `chan-size + 2` decoded ones: the decoded
channel, the decoder's in-flight block and the cursor's current block; only
one pass is open at a time besides an abandoned tail) and testable (tests pass a factory that re-decodes an in-memory slice of
RLP bytes on every call, or one over a temporary LevelDB).

Opening the same LevelDB several times read-only is safe: the reader opens
with `readOnly`, which takes a shared `flock` on `LOCK`, and each open gets its
own metrics registry. A run makes at most `ceil(p) + 1` opens of the block
directory under ratio control, the stream's plus one per pass (count control
opens one per pass, bounded by hand-outs over the range size plus fills),
each registered with the test
context's cleanup, so they are closed at exit, not before. A pass abandoned at
the end of the run leaves its reader goroutine parked on a channel send with
an open iterator; goleveldb's `Close` does not wait on iterators and `pack` is
one-shot, so this is harmless, and the source has no `Close`. A pass reads and
decodes the whole range whatever the fraction (`p = 0.05` re-reads the block
DB to offer 5% of it); acceptable at the values of `p` that matter.

The simpler alternative, one open with a fresh `NewIteratorWithStart` per
pass, needs `CreateBlockChanFromLevelDB` to accept an already-open database;
that refactor of `tests/reexecute/db.go` is not needed for this design and
the factory abstraction would survive it. Teeing the stream's own decoded
blocks into the source is rejected: the cursor can trail the stream by an
unbounded distance, so the tee buffer would be unbounded.

**Errors.** A reader error (a decode failure, a gap in the range) or a sender
recovery failure must fail the run, but `FillerSource.Next` cannot return an
error. The source records the first error, stops (every later `Next` returns
`false`), and exposes it through `Err()`. `pack` polls `source.Err()` after
every `EndTxnBatch` and after `Finish`, so a broken pass is noticed within one
source block rather than at the end of a multi-hour run. `exhausted` in the
stats is set only when the range genuinely ran dry, never on an error stop.
Between the error and the poll the builder reads `false` as "dry" and seals
normally, so the blocks emitted during the rest of that source batch (the one
being filled plus any the batch boundary drains) reach `-repacked-block-dir`
unfilled before the run fails; no summary is written, and
`repack.sh` does not check `pack`'s exit status, so a failed run leaves a
partial repacked directory that the next invocation will skip as existing.
(Extending `FillerSource.Next` to return an error would be a small change,
only `fillFromSource` and the two test doubles, but it forces an error path
on every future source for a condition only this one has; polling is enough.)

## Interaction with the builder's rules

- **Duplicate hash.** A replica has its original's hash. If the original is in
  the open block, the builder skips the replica unobserved and reports it
  `Declined` after the fill, and this source then discards it. The fraction
  lost this way depends on how close the cursor is to the stream.
- **Fit and widening.** The builder applies no gas rule; the policy decides.
  A replica's gas limit is its original's, so by `tx.Gas()` it fits wherever
  its original did (that is what `sequential_fill` admits by), and an
  oversized original that widened its block widens the block its replica lands
  in too. The multi-lane policies place by scheduler gas, known only after
  observation, and a replica running against different state can take a
  different path and use different gas than its original. `sequential_fill`
  seals a non-empty block at the first no-fit; that replica is then skipped
  rather than carried, so a large replica costs at most one wasted offer.
- **Speculative execution cost.** Every offer is an EVM execution. A fill ends
  at the first seal or at exhaustion, so over the run the source costs at most
  `p` times the stream's executions. Per fill there is no bound: under a
  multi-lane policy whose declines mark no queue (`GapDeferFrac` declines,
  validation no-fits on high-floor fillers, probe-config taints) a fill can
  walk through many candidates before one fits or the block seals, spending
  one unit of supply per candidate and one execution per candidate that is
  not a duplicate-hash skip. `cw_lazyopen75` fills end by seal once every
  reserve lane has opened, so the walk is bounded in practice, but it is not
  bounded by design. The stats report the longest walk: `walk` counts `Next`
  calls that handed out a filler and is reset by `Placed` and by `Declined`;
  since declines are reported only after the fill, the counter never spans
  two fills, so `max_walk` is the longest walk inside one fill, counting up
  to and including the filler that was placed (a fill that places its first
  offer reads 1). A cap is a follow-up below.

## Configuration

`pack`:

- `-filler-control ratio|count` (default `ratio`): what `p` limits (see
  "Two controls on `p`").
- `-filler-p <float>` (default `0`, off): the parameter `p`. Any `p > 0`
  attaches a `ReplicaFillerSource` over the run's own block range. Negative,
  NaN and infinite values are rejected (`+Inf` would never exhaust and break
  the pass accounting), as are values above 2^53 (so `uint64(p)` is exact);
  under `count` control `p` must also be an integer.
- `-filler-seed <uint64>` (default `1`): seeds the RNG. The seed affects only
  ratio control's draws; an integer `p` makes no draws at all, and a
  fractional `p` draws only in its final thinned pass.
- `-filler-p` with `-candidate-dump` is rejected, as
  `filler_injection_design.md` requires: fillers change the live state, so a
  capture taken with fillers is not replayable.

Wiring order in `pack`: validate the flags (the three above, plus the existing
`block-dir` / `current-state-dir` checks) before any database is opened;
construct the source after `OpenMainnetCChainCorethVM`, since it needs
`evm.BlockChain().Config()` for the signer and `startBlock`; call
`SetFillerSource` before the block loop; after each `EndTxnBatch`, poll
`Err()` and, the first time `Exhausted()` reads true, record that batch's
source height; after `Finish`, poll `Err()` once more (recording `end + 1` if
the source ran dry inside `Finish`), then hand `source.Stats()` plus the
recorded height to the summary builder
(`SummaryBuilder.SetFillerSourceStats`). The source itself sees no heights,
which is why `pack` records this one.

`repack.sh` gets `--filler-p "<p> <p> ..."` (`-l`), a space-separated list
whose default is a ratio sweep, and `--filler-control` (`-m`), and runs one
full policy/worker/batch sweep per value, passing each through as
`-filler-control` / `-filler-p`; the seed stays at its default. Output
subdirectory names are unchanged, so each value's sweep is written under its
own root, `<output>/filler-<control>-<p>/`: the re-execution scripts derive
`<layout>-<workers>[-batch-N]` under the blocks root and the analysis regexes
anchor on that suffix, so a suffix on the subdirectory itself would break
them, while a parent directory per value does not. With no list, one sweep
without fillers is written directly under `<output>`.

The microbench (`tests/microbench/repack_e2e_test.go`) never attaches a
source: it force-emits every window through the same hook, so a source there
would top off every window and change its steady-state figures.

## Outputs

`summary.json` gains one object, present only when a source was attached (a
nil pointer with `omitempty`):

```json
"filler_source": {
  "control": "ratio", "p": 2.5, "seed": 1,
  "passes": 3, "scanned": 123456, "offered": 61728,
  "placed": 41000, "declined": 20728, "max_walk": 37, "starved_fills": 0,
  "exhausted": false, "exhausted_at_source_height": 0
}
```

`control` and `p` are the configured control and parameter (`p` is never the
decremented remainder), and `starved_fills` counts fills ended by count
control's bound. `scanned`
counts transactions the cursor moved past (offered or skipped by the draw),
`offered` the fillers handed to the builder, `placed` and `declined` the
builder's reports (`offered == placed + declined` once the run is done),
`passes` the passes started, `max_walk` the longest walk inside one fill, up
to and including the placed filler (see "Speculative execution cost"),
`exhausted` whether the range ran
dry, and `exhausted_at_source_height` the source block height of the batch
being processed when it did, recorded by `pack` (`end + 1` when it happened
inside `Finish`, `0` when it did not happen). The existing per-block and per-run filler fields
(`packed_filler_tx_count`, `packed_filler_gas`, `stream_utilization`,
`ibp.csv` columns) need no change; `packed_filler_tx_count` equals `placed`.
For the headline figures the summary also repeats, at the top level next to
the filler counts, `packed_filler_gas_used` (the fillers' receipt gas, as
opposed to the scheduler gas in `packed_filler_gas`), `packed_total_gas_used`
(all emitted blocks' receipt gas, so the ratio is the fillers' share of
executed gas) and `filler_passes` (`passes`), and `pack` logs a "Filler
summary" line with them at the end.

## Determinism

A run is a function of the full `pack` parameter set (block range, policy,
workers, gas limit, emission mode, lookahead), the control, `p` and the seed. The RNG is
`math/rand/v2`'s `rand.New(rand.NewPCG(seed, 0))` and the draw is `Float64()`,
advanced only by draws in `Next`, which happen only while `remaining < 1`. The
number of `Next` calls per fill depends on policy decisions, which depend on
speculative execution, which is deterministic; the block channel is a single
producer in height order. So the candidates scanned, and with them the RNG
stream consumed, are a deterministic function of the run.

## Testing

Unit tests with a reader over an in-memory slice of RLP-encoded blocks,
re-decoded on every call:

- `p = 1`: every transaction of the range is offered exactly once, in block
  and index order, with the right sender, then `Next` is `false` for good;
  empty blocks are stepped over.
- `p = 0.5`, fixed seed: the offered subsequence is deterministic across two
  constructions, is a subsequence of the range, and a different seed gives a
  different one. Over a large enough range the offered fraction is close to
  `p`.
- `p = 2.5`: three passes (reader called three times); the first two offer
  everything, the third about half; a transaction offered in two passes is
  two distinct objects.
- `Declined` never leads to a re-offer; `placed + declined == offered`;
  `max_walk` counts hand-outs up to and including the placed one and is reset
  by both `Placed` and `Declined`, so it never spans two fills.
- `Exhausted()` flips true exactly when the last pass ends (the `Next` that
  returns `false` at the end of the range), not before.
- A reader error stops the source: `Next` false, `Err` set, `exhausted`
  false.
- Sender recovery failure (a transaction signed for another chain) stops the
  source with `Err` set.
- Invalid `p` (negative, NaN, `+Inf`, above 2^53) is rejected by the
  constructor, as is a fractional `p` or an unknown control under count
  control.
- Count control: exactly `p` fillers are placed over as many passes as it
  takes with declines not consuming the cap, then the source is exhausted; a
  fill handed a whole pass with nothing placed is ended without exhausting
  the source and the next fill opens a fresh pass; a barren fill that starts
  mid-pass is ended at the end of the following pass; against the builder,
  a cap of 1 places one replica and skips the duplicate.
- LevelDB-backed: blocks written with `LevelDBBlockWriter` are read back
  through `CreateDecodedBlockChanFromLevelDB` at `p = 2`, so the second pass
  opens the directory read-only while the first pass's handle is still open
  (the shared-`flock` claim in "Reading blocks"); every transaction comes back
  twice as fresh objects, two opens, clean exhaustion, and the handles are
  closed by the test context's cleanup.

Builder integration, with the real source and the existing filler test
harness (`filler_test.go`): a stream fed from the same slice, `p = 1`, forced
blocks fill from the source, a replica whose original is in the open block is
skipped and lost, and the builder's double-offer check is not tripped across a
pass boundary inside one fill (`p = 2`, small range, one forced block).

`pack`: `-filler-p` with `-candidate-dump` is rejected before any state is
opened. The height bookkeeping (`exhausted_at_source_height` as the batch
height when the source runs dry inside a batch, `end + 1` inside `Finish`,
`0` otherwise) is a small pure helper exercised by a unit test, since `pack`
itself has no test.

## Follow-ups (none block the implementation)

- Whether a reverting replica (status 0) should count as useful fill, and
  whether to clamp the cursor so it never runs ahead of the stream (which
  would also remove the perturbation of originals).
- Whether ratio control also needs a per-fill walk cap. Count control ends
  a fill after a barren pass (see "Two controls on `p`"), which is the
  mechanism such a cap would use; `max_walk` from real ratio runs says
  whether it is worth adding there.
- Whether `Declined` replicas should be sampled back in on a later pass rather
  than lost (today they are skipped for good).
- Whether the seed should be exposed in `repack.sh`.
