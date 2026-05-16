# Prebuilt-Schedule Deterministic Executor Design

## Status

Draft. This document specifies a variant of the deterministic executor described in `doc/done/deterministic_parallel_evm_design.md` that consumes an externally supplied execution schedule instead of computing the schedule online from the transaction list and the live worker gas clocks.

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

A schedule is an ordered list of task placements, one entry per task in the block. For a block with `N` transactions the schedule has exactly `2*N` entries: one execution task and one validation task per transaction.

Each entry is:

```text
TaskPlacement {
    Kind     TaskKind   // Execute or Validate
    TxIndex  int        // 0..N-1
    Gas      uint64     // worker gas at which the task should start
    WorkerID int        // worker that owns the task
}
```

The schedule is provided to the executor as a whole; the executor does not stream it incrementally.

For the first implementation, the schedule is supplied through a process-global handoff (for example, a package-level variable set by the test harness or by the chain processor before invoking `Run`). A typed parameter on `Config` is the obvious follow-up, but is intentionally deferred so that the rest of the design can land without touching the broader executor wiring. See *Open Questions*.

### Schedule Well-Formedness

Independent of any runtime check, a schedule is well-formed only if:

- it contains exactly `2*N` placements for an `N`-transaction block
- each `(Kind, TxIndex)` pair appears exactly once
- each `WorkerID` is in `[0, Workers)`
- `Gas` values are non-negative `uint64`s
- every placement's start gas is strictly less than the per-worker block gas limit (`runtimeCfg.BlockGasLimit`, as installed in `perWorkerGasAdmission`)
- for every placement, the largest end gas the task could plausibly reach (start gas plus the transaction's declared `tx.Gas()` limit, plus any boundary bumps the executor charges) is also strictly less than the per-worker gas limit

The first start-gas check is statically decidable from the schedule alone. The second end-gas check is an upper bound and is conservative: if a transaction declares `tx.Gas()` of `G`, then any task that runs that transaction can charge up to `G` of execution-phase scheduler gas before it finishes (the actual scheduler gas charged for write opcodes may be smaller, but never larger than `G`). Adding `G` to the start gas gives an upper bound on the task's end gas, and that upper bound must fit under the per-worker gas limit.

If either check fails, the schedule is rejected at parse time. This makes "the worker ran out of gas mid-task" unreachable for a schedule that passed parsing.

Schedules that satisfy these checks but violate ordering constraints discovered during execution are rejected at runtime, as described below.

## Algorithm

### Parsing The Schedule

Before starting workers, the executor partitions the schedule into per-worker queues:

1. for each `WorkerID`, collect the placements whose `WorkerID` matches
2. sort each worker's placements by `Gas` ascending; ties between placements on the same worker are an ill-formed schedule and are rejected immediately

The output is `workers` FIFO queues, one per worker. Each queue is read once, in order, by its owning worker. The queue is logically immutable for the duration of the run.

Within a single worker's queue, `Gas` is strictly increasing — two tasks on the same worker cannot share a start gas, because a worker can only be doing one thing at a time.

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

- `E(i).execCompletionPos < workerPositionForGas(gas, workerID)`
- `V(i-1).commitCompletionPos < workerPositionForGas(gas, workerID)` (only checked for `i > 0`)

These are exactly the conditions the algorithmic executor enforces through `predecessorCommittedBefore` and `successorReadyBefore`. The check has two outcomes:

- both predecessors are already done at lower position: the worker proceeds into validate / reexecute-if-needed / commit, identically to today
- one of the predecessors is *not yet* done: the worker waits, retrying the check, until both are done

If either predecessor eventually completes at a position `>=` the worker's, the schedule has placed `V(i)` too early in practice (the predecessor used more gas than the schedule had room for). The worker returns a `ScheduleInvalidError` naming `V(i)`, the predecessor that finished at the wrong position, and the position it actually finished at.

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

1. **Ill-formed schedule** (missing tasks, duplicate tasks, out-of-range workers, same-`Gas` collisions on one worker, wrong number of placements, a validation placement whose scheduled start gas is not strictly greater than the start gas of its `E(i)` / `V(i-1)` predecessor, or any placement whose start gas — or worst-case end gas — does not fit under the per-worker block gas limit). All of these are pure functions of the schedule and are detected during parsing, before any worker starts. Returned as a `ScheduleInvalidError` from `Run` without executing any tx.
2. **Local rule violation at runtime** (Rule 1 backwards step, Rule 3 runtime check sees a predecessor that finished too late). Detected by the offending worker at the moment it tries to honor the placement. The worker stores the error via the existing `runErr.CompareAndSwap`/`stop.Store(true)` path, all peers unwind, `Run` returns the error.
3. **Liveness failure** is ruled out by construction once the schedule passes parsing: Rule 3's start-gas precondition removes the only configuration in which the runtime predecessor wait could halt forever (see *Why The Start-Gas Precondition Is Sufficient For Liveness*), and Rule 2's least-gas wait inherits the same termination argument the algorithmic executor relies on. A schedule that nonetheless wedges the workers (for example, because of a bug elsewhere in the executor) still falls back to the caller's `ctx.Err()` path so `Run` returns the context error rather than hanging indefinitely.

In all three cases, the executor must not write back any state. The existing path that only calls `writeBack` after every transaction is committed already enforces this.

## Implementation Sketch

A new executor type `ExecutorTypeDeterministicMVCCPrebuilt` is registered alongside the existing types in `executor.go`:

- new factory `NewDeterministicMVCCPrebuiltExecutorFactory` that builds an MVCC runtime and constructs a `PrebuiltScheduleExecutor`
- new file `prebuilt_schedule_executor.go` containing the per-worker queue partitioning, the worker loop above, and the rule checks
- shared use of `executorCore`, `slotMeta`, `slotData`, `workerPositionForGas`, `startVersionForWorkerGas`, and `commitVersionForWorkerGas` — these are unchanged
- a new package-level handoff (e.g. `var currentSchedule atomic.Pointer[Schedule]`) that the factory reads and clears at construction time, until the schedule plumbing is upgraded to flow through `Config`

The per-worker queue is a plain slice owned by the worker goroutine; no contention is needed because each entry is only ever read by its owning worker. The cross-worker checks in Rules 2 and 3 read the same `slotMeta` atomics and `executorCore.workerGasConsumed` that the algorithmic executor already reads.

`runExecutionTask` and `runValidationTask` from the algorithmic executor are reused directly. They publish `execCompletionPos` and `commitCompletionPos` exactly as today, which is what Rule 3 reads.

The advance step in Rule 1 calls the existing `executorCore.AddTopLevelGas(workerID, delta)` with `delta = next.Gas - currentGas`. This is the same primitive the algorithmic executor uses for boundary bumps, so it is already understood by the worker gas clock and by all schedulers that consume it.

## Equivalence To The Algorithmic Executor

When the supplied schedule is exactly the schedule the algorithmic executor would have produced for the same block, the prebuilt-schedule executor produces identical outcomes:

- Rule 1 only ever pads forward by zero, because algorithmic-derived `Gas` values match live gas at the moment each task was claimed
- Rule 2 succeeds without waiting, because the worker was already least-gas when the algorithmic executor claimed the task
- Rule 3 succeeds without waiting, because the algorithmic executor only enabled `V(i)` once both predecessors had committed
- snapshot and commit versions are sampled identically, because they still come from live worker gas at the boundary

The two executors are therefore intended to differ only on schedules the algorithmic executor would not have chosen — which is exactly the case the prebuilt schedule exists to support.

## Testing

The following are intended to be added in the first implementation:

- parsing
  - reject schedules with wrong task counts, duplicate entries, out-of-range worker IDs, or same-`Gas` collisions on a single worker
  - reject schedules where some `V(i)`'s scheduled start gas is not strictly greater than its `E(i)` or `V(i-1)` predecessor's scheduled start gas (the start-gas precondition from Rule 3)
  - reject schedules where some placement's start gas is `>=` the per-worker gas limit
  - reject schedules where some placement's start gas plus the corresponding transaction's `tx.Gas()` is `>=` the per-worker gas limit (the conservative end-gas check)
- Rule 1
  - schedule with `next.Gas == currentGas`: no advance; outcomes match the algorithmic executor
  - schedule with `next.Gas > currentGas`: worker gas advances; downstream snapshot/commit versions reflect the higher start
  - schedule with `next.Gas < currentGas`: `ScheduleInvalidError` naming the task, the actual gas, and the requested gas
- Rule 2
  - schedule that requires waiting on a peer: worker correctly idles until least-gas, then runs `E(i)`
  - schedule that places two `E(i)` tasks "simultaneously" on different workers: each respects the least-gas tie-break
- Rule 3
  - schedule with `V(i)` whose start gas is strictly greater than both `E(i)` and `V(i-1)` *scheduled start* gas, and where both predecessors also *complete* at strictly lower position: validation runs and commits as today
  - schedule with `V(i)` whose start gas is `<=` an `E(i)` or `V(i-1)` *scheduled start* gas: `ScheduleInvalidError` at parse time
  - schedule with `V(i)` whose start gas is strictly greater than both predecessors' *scheduled start* gas but where a predecessor's *actual completion* lands at `>=` `V(i)`'s position: `ScheduleInvalidError` at runtime
  - liveness: a schedule that satisfies the start-gas precondition but stages many same-worker waits still finishes without context cancellation
- equivalence
  - capture the schedule the algorithmic executor produces (by instrumenting `acquireNextTask`), feed it into the prebuilt executor, and assert identical receipts, gas usage, and final state
- failure cleanup
  - on any of the above errors, no writeback to the underlying `StateDB` occurs

## Open Questions

These are not blocking for the first implementation but should be resolved before the prebuilt executor is wired into production block processing.

- **Schedule plumbing.** The first implementation uses a package-level handoff for the schedule. The cleaner path is a typed field on `Config` (or a new `RunOption`) so multiple concurrent runs cannot collide. Deferred to keep this design self-contained.
- **Source of the schedule.** This document does not specify the block builder side. The builder may construct schedules by running an offline simulation, by using a learned policy, or by hand. The on-disk representation, signing, and transport of the schedule are out of scope here.
- **Deadlock detection.** The start-gas precondition rules out the practically interesting halting case, and context cancellation is the catch-all. A targeted deadlock check (every live worker is blocked on a predecessor that is itself blocked behind it) could still be useful to surface executor bugs faster, but is no longer the front-line liveness guarantee.
- **Schedule for re-execution.** When validation fails and a transaction re-executes, the re-execution consumes additional worker gas not predicted by the schedule. Today the schedule only names start positions, so re-execution simply pushes the worker's actual gas forward and the next task's Rule 1 advance becomes a zero (or a backwards step, which is the schedule-invalid path). Whether a schedule should be allowed to *forbid* re-execution by tightening the gas budget between adjacent tasks is left open.
- **Interaction with per-worker gas admission.** The schedule is parsed with the per-worker block gas limit in hand and is rejected if any start gas (or worst-case end gas, given `tx.Gas()`) does not fit under that limit. `perWorkerGasAdmission` and the EVM worker top-level gas counter have been collapsed into a single per-worker quantity — `RemainingGas(workerID) = blockGasLimit - evm.TopLevelGasConsumed(workerID)` — so "remaining gas" and "block-gas-limit minus scheduler gas" are by construction the same number. Rule 1's `AddTopLevelGas` advance therefore eats into the same budget the parse-time end-gas check guarantees fits.
