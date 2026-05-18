# Prebuilt-Schedule Deterministic Executor Design

## Status

Implemented. This document specifies a variant of the deterministic executor described in `doc/done/deterministic_parallel_evm_design.md` that consumes an externally supplied execution schedule instead of computing the schedule online from the transaction list and the live worker gas clocks. The implementation lives in `graft/coreth/core/parallel/blockexecutor/prebuilt_schedule_executor.go` (with tests in the sibling `_test.go`) and is wired into the factory registry in `executor.go` as `ExecutorTypeDeterministicMVCCPrebuilt`.

## Goal

Allow the deterministic executor to run a fixed block under a schedule that was decided ahead of time (for example, by the block builder), rather than discovering the schedule algorithmically during execution.

Concretely:

- the executor accepts a schedule that names, for every task in the block, the worker that should run it and the worker gas at which that worker should start it
- workers consume their tasks in the order the schedule dictates, not in an order discovered from per-worker gas races
- the executor still produces exactly the same transaction outcomes as the algorithmic scheduler when the supplied schedule is consistent with the deterministic rules
- the executor detects an inconsistent schedule and surfaces it as an error rather than silently producing a different outcome

The motivation is to let an external component (a block builder or a replay tool) pin down the parallel execution plan before any worker runs, so that:

- the schedule can be cached, validated, or compared across runs without re-deriving it from a race
- the executor becomes simpler at runtime: workers consume from a per-worker FIFO instead of competing for the next task
- schedules built offline can encode placement decisions the online scheduler cannot easily make on its own

## Terminology

Throughout this document, "the worker with the least gas" (or "less gas") refers to the lexicographic minimum over `(workerGasConsumed(workerID), workerID)` among live workers — i.e., ties on gas are broken by smaller worker ID. This matches the convention in `isLeastGasWorker` in the algorithmic executor and is the same total order that `workerPositionForGas(gas, workerID)` packs into a single `uint64` for cross-task comparison.

## Non-Goals

This design does not:

- change block content, transaction ordering inside a block, or any consensus-visible quantity
- specify how the schedule is produced (block builder algorithm, learned policy, or hand-authored test schedule)
- change the MVCC block state, transaction state, version layout, or worker gas signal described in the existing deterministic design
- change validation, re-execution, or commit semantics — only the choice of *when* and *where* each task runs
- replace the algorithmic deterministic executor; the prebuilt-schedule executor is an additional executor mode that coexists with `ExecutorTypeDeterministicMVCC`

## Background

The current deterministic executor lives in `graft/coreth/core/parallel/blockexecutor/deterministic_executor.go`. Per block, it runs `cfg.Workers` goroutines. Each worker repeatedly calls `acquireNextTask`, which:

1. samples the worker's gas clock and packs it with the worker ID into a position `workerPositionForGas(gas, workerID)`
2. checks whether the worker can directly hand off into a follow-on validation task (the validation availability rule from the existing design)
3. otherwise, requires the worker to be the least-gas worker before claiming the next execution task
4. assigns a deterministic `startVersion`, validation snapshot, and `commitVersion` from the live worker gas clock at the task boundary

The schedule that emerges from this algorithm is, conceptually, a map

```text
task -> (gas, workerID)
```

where `task` is either `E(i)` (execute tx `i`) or `V(i)` (validate-and-commit tx `i`), and `(gas, workerID)` is the worker gas at which the chosen worker started that task. This map is implicit in the current implementation; nothing outside the executor sees it.

The prebuilt-schedule executor accepts this map as an input instead of producing it as a side effect.

## Schedule Format

A schedule is indexed by transaction index, with exactly one entry per transaction in the block. Each entry pins the Execute task and the Validate task for that transaction to a worker at a given start gas:

```text
TaskSlot {
    Gas      uint64     // worker gas at which the task should start
    WorkerID int        // worker that owns the task
}

TxPlacement {
    Execute  TaskSlot
    Validate TaskSlot
}

Schedule {
    Txs []TxPlacement   // length == N, indexed by tx
}
```

The per-tx shape makes several classes of malformed schedule structurally impossible: there is exactly one Execute and one Validate per transaction, so duplicate / missing / out-of-range-TxIndex / wrong-2*N-count / unknown-Kind cases cannot arise.

The schedule is provided to the executor as a whole; the executor does not stream it incrementally.

For the first implementation, the schedule is supplied through a process-global handoff (for example, a package-level variable set by the test harness or by the chain processor before invoking `Run`). A typed parameter on `Config` is the obvious follow-up, but is intentionally deferred so that the rest of the design can land without touching the broader executor wiring. See *Open Questions*.

### Schedule Well-Formedness

The parse-time checks are limited to what is *not* already structurally guaranteed and what the worker loop cannot recover from on its own:

- `Schedule.Txs` has the same length as the block's transaction list
- each `WorkerID` is in `[0, Workers)` — required to safely index the per-worker queue array
- the Rule 3 start-gas precondition holds on packed positions: `V(i).Pos > E(i).Pos`, and for `i > 0` also `V(i).Pos > V(i-1).Pos`

Everything else is deferred to runtime:

- Gas-budget overruns (a task whose start gas plus its actual gas consumption exceeds the per-worker block gas limit) surface through the existing gas admission path during execution.
- Same-`Gas` collisions on a single worker are not pre-rejected: after sorting the worker's queue by `Gas`, the second task at the same start gas simply runs at the worker's live gas after the first task finishes (or fails Rule 1's backwards-step check, at which point the run aborts).

## Algorithm

### Parsing The Schedule

Before starting workers, the executor partitions the schedule into per-worker queues:

1. for each `TxPlacement`, append a `(Kind=Execute, TxIndex, Gas)` task to its `Execute.WorkerID`'s queue and a `(Kind=Validate, TxIndex, Gas)` task to its `Validate.WorkerID`'s queue (the worker ID is implicit in the queue index, so the per-worker entry doesn't carry it)
2. sort each worker's queue by `Gas` ascending (stable sort, to preserve insertion order for ties)

The output is `workers` FIFO queues, one per worker. Each queue is read once, in order, by its owning worker. The queue is logically immutable for the duration of the run.

`Gas` is not required to be strictly increasing within a worker's queue. Two tasks with the same `Gas` are kept in their original insertion order; when the second one is popped, the worker's live gas will already be above the schedule's gas (the first task ran in between), and Rule 1's strict backwards check will fire on the second task. The parser does not pre-reject same-`Gas` collisions because the runtime handles them uniformly with any other "schedule's gas value is below the worker's actual progress" case.

### Worker Loop

Each worker runs the following loop until its queue is empty:

```text
for next := queue.Pop(); next != nil; next = queue.Pop() {
    currentGas := workerGasConsumed(workerID)
    if next.Gas < currentGas {
        return scheduleInvalidError(next, currentGas)
    }
    if next.Gas > currentGas {
        advanceWorkerGasTo(workerID, next.Gas)
    }
    switch next.Kind {
    case Execute:
        waitUntilLeastGasWorker(workerID, next.Gas)
        runExecutionTask(next.TxIndex)
    case Validate:
        waitForValidationPreconditions(next.TxIndex, next.Gas)
        runValidationTask(next.TxIndex)
    }
}
```

The three rules below define what each step means.

### Rule 1: Advance Worker Gas To The Task Start

When a worker pops a task, its current gas clock should reflect everything it has done so far on this block. The popped task names a start gas. There are three cases:

- `next.Gas == currentGas`: the worker is exactly at the scheduled start position. Continue to the task.
- `next.Gas > currentGas`: the worker's previous task finished earlier than the schedule predicted. The worker advances its top-level gas counter forward to `next.Gas` (consuming `next.Gas - currentGas` of scheduler-only gas) so that downstream snapshot/commit versions match the schedule. The advance is *not* charged to consensus gas; it is only a top-level scheduler clock adjustment, in the same spirit as the existing `AddTopLevelGas` boundary bumps.
- `next.Gas < currentGas`: the worker's previous task already used more gas than the schedule predicted. The schedule cannot be honored. The executor returns a `ScheduleInvalidError` describing the offending task, the worker's actual current gas, and the requested start gas.

The asymmetric handling is intentional. Padding the schedule forward is harmless and matches what the algorithmic scheduler would do (it would simply idle, and its gas clock would not move until it took its next task). Going backwards is impossible — the worker has already published commit/exec boundaries at the higher gas, and those boundaries are what later validation snapshots and re-execution see.

### Rule 2: Execution Task Least-Gas Wait

An execution task `E(i)` is scheduled at `(gas, workerID)`. Before the worker calls into `runExecutionTask`, it must wait until it is the least-gas worker among workers that have not exhausted their queue. Ties go to the smaller `WorkerID`, exactly as in the algorithmic executor.

This preserves the snapshot visibility rule: `startVersion = (workerGasAtTaskStart, 0)` must not observe writes committed by peers at the same gas. If the worker started executing before its peers reached `gas`, a peer could commit at `gas` and the in-flight execution would either miss that commit or race with it.

A well-formed schedule that respects the deterministic ordering rules will not cause workers to wait indefinitely here: every execution task's `Gas` will be reachable by all peers (each peer's queue eventually advances at least to `gas`). A schedule that fails this property will deadlock or fall back to the schedule-invalid path described in *Liveness And Error Surfaces* below.

### Rule 3: Validation Task Predecessor Check

A validation task `V(i)` is scheduled at position `(gas, workerID)`. Before the worker runs it, two predecessor checks must hold. The first is on *scheduled start gases* (a precondition that can be evaluated entirely from the schedule itself), and the second is on *actual completion positions* (a runtime wait on the predecessor tasks).

**Precondition on scheduled start gases.** Let `startGasOf(task)` denote the start gas the schedule assigns to a task. The worker checks, before any runtime wait:

- `startGasOf(V(i)) > startGasOf(E(i))`
- `startGasOf(V(i)) > startGasOf(V(i-1))` (only checked for `i > 0`)

(These comparisons are on the packed positions, so ties at the same gas are broken by smaller worker ID — i.e., the position of `V(i)` must be strictly greater than the position of each predecessor under the same total order.)

If either precondition fails, the schedule has placed `V(i)` no later than a task it depends on. The worker returns a `ScheduleInvalidError` immediately, naming `V(i)` and the predecessor whose start gas was not earlier.

This precondition is purely a function of the schedule, so an equivalent check can run during schedule parsing for fail-fast. Performing it again at task-pop time keeps the worker loop self-contained and matches the structure of the runtime checks below.

**Runtime check on actual completion positions.** Once the precondition holds, the worker still has to ensure each predecessor has actually finished before it touches the per-tx state:

- `E(i).execCompletionPos <= workerPositionForGas(gas, workerID)`
- `V(i-1).commitCompletionPos <= workerPositionForGas(gas, workerID)` (only checked for `i > 0`)

These match the conditions the algorithmic executor enforces through `predecessorCommittedBefore` and `successorReadyBefore`, both of which use `<=`. The non-strict comparison is what makes same-worker handoff work in practice: when `E(i)` and `V(i)` are on the same worker and `V(i)` is scheduled at `E(i)`'s end gas, the worker's live position at `V(i)`'s start equals `E(i).execCompletionPos` exactly. (Note that the parse-time *precondition* above is still strict — `V(i).Pos > E(i).Pos` on packed positions — because it compares *scheduled start* positions, where a same-worker tie is genuinely degenerate.)

The check has two outcomes:

- both predecessors are already done at lower-or-equal position: the worker proceeds into validate / reexecute-if-needed / commit, identically to today
- one of the predecessors is *not yet* done: the worker waits, retrying the check, until both are done. The two predecessors are polled independently — whichever one lands first can be validated against `myPos` without waiting on the other

If either predecessor eventually completes at a position `>` the worker's, the schedule has placed `V(i)` too early in practice (the predecessor used more gas than the schedule had room for). The worker returns a `ScheduleInvalidError` naming `V(i)`, the predecessor that finished at the wrong position, and the position it actually finished at.

The runtime body of validate / reexecute / commit is unchanged from the algorithmic executor: validate the read set, re-execute on failure with a fresh tagged snapshot, then commit at `(workerGasAtCommit, txIndex)`.

#### Why The Start-Gas Precondition Is Sufficient For Liveness

The runtime wait on actual completion positions could in principle halt: a worker holding `V(i)` is waiting for `E(i)` or `V(i-1)` to publish a completion position. The start-gas precondition rules out the only configuration in which that wait would never finish.

Suppose `V(i)`'s worker is currently the worker with the least gas (under the tie-break-by-worker-ID total order). It is waiting on `E(i)` (the argument for `V(i-1)` is symmetric).

- By the precondition, `startGasOf(E(i)) < startGasOf(V(i))`.
- Because `V(i)`'s worker is the least-gas worker, every other live worker has a packed position `>= V(i)`'s, which is `> startGasOf(E(i))`.
- In particular, `E(i)`'s worker has a packed position `> startGasOf(E(i))`. By Rule 1, that worker has already popped `E(i)` and advanced its gas to (or past) `E(i)`'s start, so `E(i)` is either currently running or already finished. `E(i)`'s worker is not waiting in Rule 1's pop or Rule 2's least-gas check on `E(i)`: if it were, its position would still be exactly `startGasOf(E(i))`, contradicting the strict inequality.
- A currently running execution task finishes in bounded EVM steps and publishes `execCompletionPos`. A finished one already has. Either way, `V(i)`'s worker eventually observes the completion and exits the wait.

So as long as every validation placement satisfies the start-gas precondition (and the schedule is otherwise well-formed), no worker can be permanently stuck on the runtime predecessor wait. The remaining liveness obligation falls on Rule 2, which is liveness-preserving by the same argument the algorithmic executor already relies on: the global least-gas worker can always either start an execution task or pop a validation task whose predecessors have already passed it.

## Validation Snapshot And Commit Version

The schedule names the *start* position of each task. The validation snapshot and `commitVersion` are still derived from live worker gas at the task boundary, as in the algorithmic executor. The schedule does not pin where the task ends, because:

- the actual execution and commit work consumes real consensus gas that the schedule does not predict at byte-for-byte precision
- the existing validation and snapshot version model already uses live worker gas at boundaries, so reusing it keeps the version semantics identical between the two executors

The schedule's contract is therefore: *if the schedule places `V(i)` at gas `g`, then by the time worker `WorkerID` reaches `g`, both `E(i)` and `V(i-1)` must already have finished*. The schedule does not predict the finishing gas of any task.

## Liveness And Error Surfaces

Three failure modes are possible.

1. **Ill-formed schedule** caught at parse time: `Schedule.Txs` length mismatch, out-of-range `WorkerID`, or a violation of the Rule 3 start-gas precondition. Returned as a `ScheduleInvalidError` from `Run` without executing any tx.
2. **Local rule violation at runtime**:
   - Rule 1 backwards step (worker's live gas exceeds the next task's scheduled start). This includes the cases the parser intentionally defers: same-`Gas` collisions on a worker, gas-budget overruns from a previous task that consumed more than the schedule predicted (notably re-execution), and any other situation where the schedule's gas value is below the worker's actual progress.
   - Rule 3 runtime check sees a predecessor that finished at a position `>` the worker's.
   
   Detected by the offending worker at the moment it tries to honor the placement. The worker stores the error via the existing `runErr.CompareAndSwap`/`stop.Store(true)` path, all peers unwind, `Run` returns the error.
3. **Liveness failure** is ruled out by construction once the schedule passes parsing: Rule 3's start-gas precondition removes the only configuration in which the runtime predecessor wait could halt forever (see *Why The Start-Gas Precondition Is Sufficient For Liveness*), and Rule 2's least-gas wait inherits the same termination argument the algorithmic executor relies on. The argument also depends on Rule 1's strict backwards-step error: if a worker overshoots its next scheduled task, the resulting `ScheduleInvalidError` sets the global stop flag, which every wait loop polls at the top of each iteration, so no peer waiter is left hanging. A schedule that nonetheless wedges the workers (for example, because of a bug elsewhere in the executor) still falls back to the caller's `ctx.Err()` path so `Run` returns the context error rather than hanging indefinitely.

In all three cases, the executor must not write back any state. The existing path that only calls `writeBack` after every transaction is committed already enforces this.

## Implementation Sketch

A new executor type `ExecutorTypeDeterministicMVCCPrebuilt` is registered alongside the existing types in `executor.go`:

- new factory `NewDeterministicMVCCPrebuiltExecutorFactory` that builds an MVCC runtime and constructs a `PrebuiltScheduleExecutor`
- new file `prebuilt_schedule_executor.go` containing the per-worker queue partitioning, the worker loop above, and the rule checks
- shared use of `executorCore`, `slotMeta`, `slotData`, `workerPositionForGas`, `startVersionForWorkerGas`, and `commitVersionForWorkerGas` — these are unchanged
- a package-level handoff (`var currentSchedule atomic.Pointer[Schedule]` with `SetCurrentSchedule` setter) that the factory `Swap`-loads back to `nil` at construction time, until the schedule plumbing is upgraded to flow through `Config`

The per-worker queue is a plain slice owned by the worker goroutine; no contention is needed because each entry is only ever read by its owning worker. The cross-worker checks in Rules 2 and 3 read the same `slotMeta` atomics and `executorCore.workerGasConsumed` that the algorithmic executor already reads.

`runExecutionTask` and `runValidationTask` mirror the algorithmic executor's bodies (same MVCC version sampling, same `execCompletionPos`/`commitCompletionPos` publication, same re-execution path on validation failure). They are copied into `prebuilt_schedule_executor.go` rather than shared, with one intentional difference: the prebuilt versions do *not* restore `state.Store(slotReady)` on intermediate error paths inside `runValidationTask`. In the prebuilt model each task is consumed once from a per-worker FIFO and any error aborts the run via `storeErr`/`stop`, so there is no peer or retry that could observe a half-rolled-back state.

The advance step in Rule 1 calls the existing `executorCore.AddTopLevelGas(workerID, delta)` with `delta = next.Gas - currentGas`. This is the same primitive the algorithmic executor uses for boundary bumps, so it is already understood by the worker gas clock and by all schedulers that consume it.

## Equivalence To The Algorithmic Executor

When the supplied schedule is exactly the schedule the algorithmic executor would have produced for the same block, the prebuilt-schedule executor produces identical outcomes:

- Rule 1 only ever pads forward by zero, because algorithmic-derived `Gas` values match live gas at the moment each task was claimed
- Rule 2 succeeds without waiting, because the worker was already least-gas when the algorithmic executor claimed the task
- Rule 3 succeeds without waiting, because the algorithmic executor only enabled `V(i)` once both predecessors had committed
- snapshot and commit versions are sampled identically, because they still come from live worker gas at the boundary

The two executors are therefore intended to differ only on schedules the algorithmic executor would not have chosen — which is exactly the case the prebuilt schedule exists to support.

## Testing

The following tests are implemented in `prebuilt_schedule_executor_test.go`:

- parsing
  - reject schedules with `Schedule.Txs` length not matching the block's transaction count
  - reject schedules with an out-of-range `WorkerID`
  - reject schedules where some `V(i)`'s scheduled start position is not strictly greater than its `E(i)` or `V(i-1)` predecessor's scheduled start position under the packed total order (the start-gas precondition from Rule 3)
- Rule 1
  - schedule with `next.Gas == currentGas`: no advance; outcomes match the algorithmic executor
  - schedule with `next.Gas > currentGas`: worker gas fast-forwards; downstream snapshot/commit versions reflect the higher start
  - schedule with `next.Gas < currentGas`: `ScheduleInvalidError` at runtime, naming the task and the requested gas
- Rule 2
  - direct unit test of `isLeastGasWorker` for the tie-break-by-`WorkerID` semantics, plus a multi-worker smoke test
- Rule 3
  - schedule with `V(i)` whose start position is strictly greater than both `E(i)` and `V(i-1)` *scheduled start* position, and where both predecessors also *complete* at a position `<= V(i)`'s: validation runs and commits as today
  - schedule with `V(i)` whose start position is `<=` an `E(i)` or `V(i-1)` *scheduled start* position: `ScheduleInvalidError` at parse time
  - schedule with `V(i)` whose start position is strictly greater than both predecessors' *scheduled start* position but where a predecessor's *actual completion* lands at `>` `V(i)`'s position: `ScheduleInvalidError` at runtime
- liveness
  - many-same-worker waits in a single-worker schedule finishes without context cancellation
  - chained multi-worker V dependencies (V(i) on worker W and V(i-1) on worker W'≠W) finish — exercises the recursive part of the liveness argument
  - a Rule 1 backwards error on one worker correctly propagates `stop` to break any peer's Rule 2 / Rule 3 wait
- equivalence
  - run the algorithmic executor and the prebuilt executor on the same block (with a hand-constructed natural-progression schedule) and assert identical per-tx gas-used in the receipts
- re-execution
  - validation that fails once and triggers re-execution succeeds when no follow-on task on the same worker would have its scheduled gas overshot
  - re-execution that overshoots the next task's scheduled gas produces a Rule 1 backwards `ScheduleInvalidError`
- failure cleanup
  - on any of the above errors, no writeback to the underlying `StateDB` occurs

## Open Questions

These are not blocking for the first implementation but should be resolved before the prebuilt executor is wired into production block processing.

- **Schedule plumbing.** The first implementation uses a package-level handoff for the schedule. The cleaner path is a typed field on `Config` (or a new `RunOption`) so multiple concurrent runs cannot collide. Deferred to keep this design self-contained.
- **Source of the schedule.** This document does not specify the block builder side. The builder may construct schedules by running an offline simulation, by using a learned policy, or by hand. The on-disk representation, signing, and transport of the schedule are out of scope here.
- **Deadlock detection.** The start-gas precondition rules out the practically interesting halting case, and context cancellation is the catch-all. A targeted deadlock check (every live worker is blocked on a predecessor that is itself blocked behind it) could still be useful to surface executor bugs faster, but is no longer the front-line liveness guarantee.
- **Schedule for re-execution.** When validation fails and a transaction re-executes, the re-execution consumes additional worker gas not predicted by the schedule. Today the schedule only names start positions, so re-execution either fits silently (when the re-execution finishes before the next task's scheduled gas) or pushes the worker's actual gas past the next task's start gas, in which case the next pop hits Rule 1's backwards-step path and the run aborts with a `ScheduleInvalidError`. Whether a schedule should be allowed to *forbid* re-execution by tightening the gas budget between adjacent tasks, or to *expect* re-execution by leaving slack, is left open.
- **Interaction with per-worker gas admission.** Gas-budget overruns are not pre-rejected at parse time; the schedule's `Gas` values are treated as scheduling intent, not as gas-limit assertions. `perWorkerGasAdmission` and the EVM worker top-level gas counter have been collapsed into a single per-worker quantity — `RemainingGas(workerID) = blockGasLimit - evm.TopLevelGasConsumed(workerID)` — so a task whose actual gas consumption exceeds the per-worker block gas limit surfaces through the existing gas-admission path during execution (the algorithmic executor relies on the same mechanism). Rule 1's `AddTopLevelGas` advance also eats into the same budget, so a schedule whose forward-advance fast-forwards past the per-worker gas limit will fail through that same path.
