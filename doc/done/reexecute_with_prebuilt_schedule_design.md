# Reexecute with Prebuilt Schedule Design

## Status

Implemented. This document specifies how the C-Chain reexecution tool
(`tests/reexecute/c/vm_reexecute.go`) feeds stored schedules into the
prebuilt-schedule deterministic executor
(`graft/coreth/core/parallel/blockexecutor/prebuilt_schedule_executor.go`)
during block replay.

The schedules themselves are produced by `CrossWorkerConflictPolicy` (see
`doc/done/cross_worker_conflict_policy_design.md`) and written to LevelDB
alongside the repacked blocks by `LevelDBBlockWriter` (see
`tests/repack/blockdb.go`).

## Goal

Today the reexecution tool reads a LevelDB stream of `(height, blockBytes)`
pairs and feeds each block through the configured VM. The VM picks an
executor (algorithmic deterministic MVCC, BlockSTM, etc.) based on the VM
config — but the **prebuilt-schedule** executor cannot be selected here
because it expects a `Schedule` to be installed via
`blockexecutor.SetCurrentSchedule` before every `executor.Run`, and the
reexecution loop has no schedule source.

This design plumbs the schedule alongside the block:

1. The block-stream reader fetches the schedule for each block height (if
   one exists) from the same LevelDB.
2. Before each block is verified, the reexecution loop installs the
   decoded schedule via `SetCurrentSchedule`.
3. The prebuilt-schedule executor consumes the schedule for that block.

The end result: the same `vm_reexecute.go` driver can replay a stored block
range under any executor mode — including prebuilt-schedule — by adding a
single new VM config preset and one new schedule-aware block-stream
function.

## Non-Goals

- Change the schedule encoding on disk. The current
  `tests/repack/blockdb.go` format (key `sch/<bigEndian height>`, value
  `0x01 + RLP([]txPlacementRLP)`) is retained.
- Change the prebuilt-schedule executor's `Schedule` shape or its
  `SetCurrentSchedule` contract.
- Change how schedules are *produced*. Production is the
  `CrossWorkerConflictPolicy` path through `LevelDBBlockWriter`.
- Make `vm_reexecute.go` produce schedules on the fly when none are
  stored. The replay scope assumes schedules already exist for the blocks
  the user wants to replay under the prebuilt executor.

## Storage Layout

Schedules already share the same LevelDB instance as the blocks they
correspond to, at a parallel keyspace:

```text
Block key    : bigEndianUint64(height)              // reexecute.BlockKey
Schedule key : "sch/" + bigEndianUint64(height)     // tests/repack/blockdb.go
```

Layout properties relied on by this design:

- **Lex-order separation.** Realistic block heights have first byte `0x00`
  (height < 2^56). The `sch/` prefix starts with `0x73`. The
  `NewIteratorWithStart(BlockKey(startBlock))` iterator visits every
  in-range block key before reaching any `sch/` key, so existing block
  streamers (e.g., `tests/reexecute/db.go`'s `CreateBlockChanFromLevelDB`)
  are unchanged — they break out when `currentHeight > endBlock`, well
  before the iterator would reach schedule keys.
- **Atomic block+schedule pair.** `LevelDBBlockWriter.WriteBlock`
  enqueues both keys into the same `database.Batch` before the size-based
  flush check, so a crash cannot split the pair.
- **Schedule may be absent.** A block written without a producing policy
  (e.g., from `SequentialFillPolicy`) has no `sch/<height>` entry. The
  reexecute reader treats `database.ErrNotFound` on the schedule key as
  "no schedule for this height" and surfaces that to the caller as a nil
  schedule rather than an error.

### Storage Refactor: `tests/reexecute/schedule.go`

The schedule encoding currently lives in `tests/repack/blockdb.go`, which
the lower-level `tests/reexecute` package cannot import (the dependency
flows `tests/repack → tests/reexecute`, not the reverse). To avoid an
import cycle, the encoding helpers move down to `tests/reexecute`:

```text
tests/reexecute/schedule.go  (new):
    func ScheduleKey(height uint64) []byte
    func EncodeSchedule(s *blockexecutor.Schedule) ([]byte, error)
    func DecodeSchedule(raw []byte) (*blockexecutor.Schedule, error)
    type taskSlotRLP    struct { Gas uint64; WorkerID uint32 }
    type txPlacementRLP struct { Execute, Validate taskSlotRLP }
    const  ScheduleEncodingVersion byte = 0x01
    const  ScheduleWorkerIDLimit          = 1 << 16
```

`tests/repack/blockdb.go` is rewritten to call `reexecute.ScheduleKey` /
`reexecute.EncodeSchedule`. The on-disk format is byte-identical to the
current one — only the Go-package home changes.

This refactor is the minimal change needed for `tests/reexecute/c` to read
and decode schedules without taking a dependency on the higher-level
`tests/repack` package.

## Reader API

`CreateBlockChanFromLevelDB` in `tests/reexecute/db.go` is extended in
place to also fetch the schedule for each block height. Because the
schedule lives in the same LevelDB the function already has open, the
extra work is one `db.Get(ScheduleKey(height))` per block — cheaper than
running a second iterator and simpler than maintaining two parallel APIs.

```text
type BlockResult struct {
    BlockBytes    []byte
    ScheduleBytes []byte   // nil when no sch/<height> entry exists  (NEW)
    Height        uint64
    Err           error
}

// signature unchanged
func CreateBlockChanFromLevelDB(
    tc tests.TestContext,
    sourceDir string,
    startBlock, endBlock uint64,
    chanSize int,
) (<-chan BlockResult, error)
```

Behavior:

- Iterates block keys exactly as today
  (`NewIteratorWithStart(BlockKey(startBlock))`, break when
  `currentHeight > endBlock` or `len(key) != Uint64Size`).
- For each block, performs `db.Get(ScheduleKey(height))` on the same
  handle:
  - On `database.ErrNotFound`: emit `ScheduleBytes: nil`. This is the
    expected case for blocks produced by policies that don't emit a
    schedule (e.g., `SequentialFillPolicy`) and for source-chain blocks
    pre-repack.
  - On any other error: emit the error and stop.
- Schedule bytes are emitted **raw**; the consumer decodes them via
  `reexecute.DecodeSchedule`. This keeps the reader oblivious to
  executor-package types and lets non-prebuilt consumers ignore the
  field entirely.

Existing callers — `tests/repack/pack/main.go` (source blocks) and
`tests/repack/block_reader.go` (its `DecodedBlockResult` only exposes the
block today) — keep compiling unchanged because they read other fields
of `BlockResult`; the new `ScheduleBytes` is simply ignored. Only the
reexecute driver in `tests/reexecute/c/vm_reexecute.go` actually consumes
the new field.

## Reexecution Plumbing

`tests/reexecute/c/vm_reexecute.go` changes:

1. **New config preset** in the `predefinedConfigs` map, e.g.
   `"parallel-deterministic-mvcc-prebuilt-delta"`, sets
   `parallel-execution-type = "deterministic-mvcc-prebuilt"` and
   `parallel-txn-state-type = "delta"`.

2. **Per-block schedule install.** The existing
   `CreateBlockChanFromLevelDB` call site is unchanged — the channel
   now carries `ScheduleBytes` automatically. The executor loop becomes:

   ```text
   for blkResult := range blkChan {
       if blkResult.Err != nil { return error }
       if blkResult.ScheduleBytes != nil {
           schedule, err := reexecute.DecodeSchedule(blkResult.ScheduleBytes)
           if err != nil { return error }
           blockexecutor.SetCurrentSchedule(schedule)
       }
       if err := e.execute(ctx, blkResult.BlockBytes); err != nil { return err }
   }
   ```

   `SetCurrentSchedule` is called *before* `e.execute`, which itself calls
   `vm.ParseBlock → blk.Verify`. The executor factory inside `Verify`
   pops the installed schedule via `takeCurrentSchedule`. When the VM is
   configured with a non-prebuilt executor (e.g.,
   `parallel-deterministic-mvcc-delta`), the factory never calls
   `takeCurrentSchedule`, so installing a schedule has no effect — the
   loop above is safe under both modes and adds only the
   `db.Get(ScheduleKey(height))` cost when a schedule is present.

   For blocks that have no stored schedule, the loop skips the install.
   With the non-prebuilt executor configured this is the normal case;
   with the prebuilt executor configured this triggers the
   missing-schedule error path. See *Missing Schedule Handling* below.

3. **Sequential install is race-free.** `SetCurrentSchedule` and
   `takeCurrentSchedule` use `atomic.Pointer.Swap` under the hood, and
   the reexecution loop is single-threaded (one block at a time,
   sequentially). Each iteration installs → executes → moves on, with
   the executor's `takeCurrentSchedule` happening synchronously inside
   `blk.Verify`. There is no overlap window. This matches how the
   end-to-end tests in `tests/microbench/repack_cross_worker_prebuilt_test.go`
   already use the helper.

   *Leftover on early error.* If `e.execute` fails before reaching the
   executor factory (e.g., `ParseBlock` fails), the just-installed
   schedule stays parked in the package-global. For the single-shot
   reexecute driver this is harmless — the process exits with the
   error. A long-running embedder reusing `SetCurrentSchedule` would
   need to clear the slot defensively.

## Missing Schedule Handling

When a block in the requested range has no `sch/<height>` entry and the VM
is configured as the prebuilt executor, `takeCurrentSchedule` returns a
`ScheduleInvalidError{Stage: "parse", Reason: "no schedule installed"}`,
which propagates up through `state_processor.processParallel` and aborts
the reexecution.

Three design options exist:

1. **Strict** (recommended): the prebuilt config preset requires that
   every block in `[startBlock, endBlock]` has a schedule. A missing
   schedule is a fatal error with a clear message naming the height.
   This is what the executor's existing contract enforces.

2. **Soft fallback**: extend the prebuilt factory so that when
   `takeCurrentSchedule` finds nothing, the factory builds the *algorithmic*
   deterministic MVCC executor instead. This requires a new factory
   wrapper but lets the user mix scheduled and unscheduled blocks in one
   range. Tradeoff: silently changes scheduling semantics mid-range,
   which can confound benchmarking.

3. **Pre-scan**: before starting the executor loop, scan
   `[startBlock, endBlock]` and refuse to start if any height lacks a
   schedule. Cheaper failure than option 1 because the user sees the
   missing-schedule list before any block runs, but adds an O(range)
   keyspace scan.

This design picks **option 1** for the first implementation. The error
message names the offending height and key so the user can correlate
with their pack run. Options 2 and 3 are recorded as open questions
(below) in case a future workload mixes producers.

## Implementation Sketch

The implementation lands as four small changes plus the new reader:

1. **Storage refactor**.
   - Add `tests/reexecute/schedule.go` with `ScheduleKey`,
     `EncodeSchedule`, `DecodeSchedule`, the RLP wrapper types, and the
     `ScheduleEncodingVersion` / `ScheduleWorkerIDLimit` constants.
     Content is verbatim what `tests/repack/blockdb.go` has today
     (renamed to exported symbols).
   - `tests/repack/blockdb.go` is rewritten to call into
     `tests/reexecute`. The schedule-encoding round-trip test in
     `tests/repack/cross_worker_conflict_policy_test.go` continues to
     work (it uses package-internal symbols today; after the move it
     will call the exported `reexecute.EncodeSchedule` /
     `reexecute.DecodeSchedule`).

2. **Schedule field on `BlockResult`**.
   - Add `ScheduleBytes []byte` to `BlockResult` in
     `tests/reexecute/db.go`.
   - Inside `CreateBlockChanFromLevelDB`, after iterating to a block,
     call `db.Get(ScheduleKey(height))`. On `database.ErrNotFound`
     populate `ScheduleBytes: nil`; on other errors emit the error and
     stop.
   - No new function or struct is introduced — existing callers see the
     new field but read only the fields they already used.

3. **`vm_reexecute.go` config + install**.
   - Add the new preset key to `predefinedConfigs`.
   - Wrap the existing `blkResult` loop body: when `ScheduleBytes` is
     non-nil, decode via `reexecute.DecodeSchedule` and call
     `blockexecutor.SetCurrentSchedule(schedule)` before `e.execute(...)`.
     No branching on executor type is needed: the install is a no-op
     for non-prebuilt VM configs since the algorithmic factory never
     calls `takeCurrentSchedule`.

4. **Documentation**.
   - This design does not change the prebuilt-schedule executor's
     `SetCurrentSchedule` handoff; the *Schedule plumbing* open question
     in `doc/done/prebuilt_schedule_deterministic_executor_design.md`
     remains open and is its own follow-up. The contribution here is
     limited to establishing the reexecute-time callsite for the
     existing handoff and to the storage / encoding move described
     above.

## Testing

- **Unit**:
  - `tests/reexecute/schedule_test.go` covers encode→decode round-trip,
    empty-payload rejection, version-byte rejection, negative-WorkerID
    rejection at encode time, oversized-WorkerID rejection at decode
    time, and the schedule-key shape (length and `sch/` prefix).
  - `TestScheduleEncodeDecodeRoundTrip` in
    `tests/repack/cross_worker_conflict_policy_test.go` continues to
    exercise the round-trip end-to-end (policy emits a schedule,
    `reexecute.EncodeSchedule` round-trips it).

- **End-to-end (existing path)**:
  - `tests/microbench/repack_cross_worker_prebuilt_test.go` already
    drives a policy-produced schedule through the prebuilt-schedule
    executor on a real Coreth `chain.InsertChain` path and asserts
    per-receipt parity against the algorithmic executor plus zero
    re-executions via the global counter. This is the closest existing
    coverage to a full reexecute-shaped pipeline, minus the LevelDB
    storage round-trip.

- **End-to-end (follow-up)**: a future test under `tests/reexecute/c/`
  that pre-builds a small VM state via the existing pack pipeline
  (producing block+schedule entries in a real LevelDB), then invokes
  `benchmarkReexecuteRange` with the new
  `parallel-deterministic-mvcc-prebuilt-delta` preset and asserts the
  run completes through the loaded schedules. Deferred — the LevelDB
  fixture requires non-trivial Coreth state setup, and the storage
  round-trip is already exercised piecewise by the round-trip unit
  test plus the microbench end-to-end test.

## Open Questions

- **Soft fallback for unscheduled blocks.** Should the prebuilt
  executor factory transparently fall back to the algorithmic
  deterministic MVCC executor when no schedule is installed, so a range
  of blocks can mix producers? Defer until a real workload needs it.
- **Per-block VM config switching.** If we later want different
  executors for different blocks in the same range (e.g., prebuilt for
  the schedule-bearing tail of a range and algorithmic for the
  schedule-less head), the per-`Run` schedule install needs to be
  replaced by a typed `Config` field on `blockexecutor.Config` — the
  longer-term resolution to the *Schedule plumbing* open question in
  the prebuilt-schedule executor design doc.
- **Schedule-key compaction.** Once the prebuilt executor is wired into
  production block processing, the persistent `sch/<height>` entries
  become long-lived. A future change might either trim them after a
  retention window or co-locate them with the corresponding block in a
  combined-Put value to halve the LevelDB key count. Out of scope here.
