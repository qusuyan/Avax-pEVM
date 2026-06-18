# Worker run-time & spin-wait metric collection

## Goal

Extend executor metric collection with two new measurements:

1. **Total worker run time** — the summed wall-clock lifetime of all worker
   goroutines for a block. Collected for every multi-worker executor. Lets us
   reason about aggregate worker occupancy vs. the single-threaded critical
   path.
2. **Total spin-wait time** — for the `deterministic` and
   `deterministic-prebuilt` executors only, the time workers spend in their
   scheduler wait loops (the `runtime.Gosched()` busy-wait that blocks a worker
   until it is eligible to take the next task). Subtracting this from the total
   worker run time yields the time workers spent doing useful execution /
   validation / commit work.

Both are *summed across workers per block* and accumulate into global counters
across blocks, matching the existing metric convention (e.g.
`FirstExecutionTimes` are summed across txs).

## Background: current shape

Per-block metrics flow:

```
executor.Run() -> RunResult            (blockexecutor package)
   -> state_processor.processParallel  (Inc global counters)
      -> blockchain.go global counters (metrics.Counter)
         -> ReportStats()              (snapshot tuple)
            -> microbench CSV / b.ReportMetric
```

`RunResult` (`blockexecutor/executor.go`) carries per-tx slices plus the scalar
`FirstExecFinish`. Per-tx timings are gathered in a `[]slotDurations` (one entry
per tx) inside each executor's `Run`, then flattened into `RunResult`.

The worker pattern is shared across executors: `Run` spawns `workers`
goroutines, each running a loop that acquires a task and executes it, guarded by
a `sync.WaitGroup`.

Spin-waiting today:

- **deterministic** (`deterministic_executor.go`): the worker loop calls
  `acquireNextTask`, which busy-loops with `runtime.Gosched()` until it can claim
  a validation or win the least-gas race for an execution. The *entire*
  `acquireNextTask` call is "time spent trying to get the next task" — the
  function performs no tx work, only scheduling decisions and yielding.
- **deterministic-prebuilt** (`prebuilt_schedule_executor.go`): the worker loop
  calls `waitUntilLeastGasWorker` (Rule 2) and `waitForValidationPredecessors`
  (Rule 3), each a `runtime.Gosched()` busy-loop. These are the explicit wait
  points; the rest of the loop body does tx work.

## Design

### New `RunResult` fields

```go
// TotalWorkerRunTime is the summed wall-clock lifetime of all worker
// goroutines for this block (sum over workers of goroutine exit - entry).
TotalWorkerRunTime time.Duration
// TotalSpinWaitTime is the summed time workers spent in scheduler wait
// loops. Only populated by the deterministic and deterministic-prebuilt
// executors; zero elsewhere.
TotalSpinWaitTime time.Duration
```

### Measurement (per executor `Run`)

Both quantities are accumulated with two block-scoped `atomic.Int64`
nanosecond counters that each worker adds to exactly once, at goroutine exit —
negligible contention, no per-iteration atomics.

```go
var totalWorkerNanos atomic.Int64
var totalSpinNanos    atomic.Int64   // deterministic / prebuilt only

worker := func(workerID int) {
    workerStart := time.Now()
    var spinNanos int64              // worker-local, no atomics on the hot path
    defer func() {
        totalWorkerNanos.Add(int64(time.Since(workerStart)))
        totalSpinNanos.Add(spinNanos)
        // ... existing defers (wg.Done, workerDone) ...
    }()
    ...
}
```

Spin time is measured **at the call sites in the worker loop**, wrapping the
existing wait calls, so no executor-internal signatures change:

- **deterministic**: wrap the single `acquireNextTask` call.

  ```go
  spinStart := time.Now()
  claim, err := e.acquireNextTask(...)
  spinNanos += int64(time.Since(spinStart))
  ```

  Rationale: `acquireNextTask` does no tx work; its whole duration is the
  worker waiting for / racing to claim its next task. This captures both the
  `runtime.Gosched()` busy-wait and the scheduling probes around it.

- **deterministic-prebuilt**: wrap each `waitUntilLeastGasWorker` and
  `waitForValidationPredecessors` call the same way. (Rule 1's
  `advanceToScheduledStart` is a cheap gas-clock bump, not a wait, so it is
  excluded.)

`workerStart` is captured at goroutine entry and the lifetime is recorded in
the `defer`, so it includes everything the worker did, including spin time —
making `run - spin` the useful-work time.

### Scope of metric 1

Total worker run time is added to every executor that spawns a worker pool:

- `sequential-validate` (`sequential_validate_executor.go`)
- `deterministic` / `deterministic-shared-gas` (`deterministic_executor.go`)
- `deterministic-prebuilt` (`prebuilt_schedule_executor.go`)
- `block-stm` (`block_stm_executor.go`)

The single-goroutine `sequential` executor (`sequential_executor.go`) has no
worker pool; it leaves both fields zero (its run loop *is* the block-execution
time already reported elsewhere).

Metric 2 (spin-wait) is populated only by `deterministic` (both gas variants,
which share `deterministic_executor.go`) and `deterministic-prebuilt`. Other
executors leave `TotalSpinWaitTime` zero.

### Plumbing

1. **state_processor.go** `processParallel`: after running, increment two new
   counters once per block:

   ```go
   workerRunTimer.Inc(result.TotalWorkerRunTime.Nanoseconds())
   workerSpinWaitTimer.Inc(result.TotalSpinWaitTime.Nanoseconds())
   ```

2. **blockchain.go**: register
   - `chain/workers/run-time` → `workerRunTimer`
   - `chain/workers/spin-wait` → `workerSpinWaitTimer`

   add both to `ReportStats()` (two extra `int64` return values, appended to
   the existing tuple) and to `ClearStats()`.

3. **ReportStats callers** (4 sites) updated for the two new trailing values:
   - `tests/microbench/benchmark_test.go` (×2) — consume them.
   - `tests/microbench/repack_e2e_test.go` — consume / report.
   - `tests/microbench/repack_cross_worker_prebuilt_test.go` — discard with `_`.

4. **microbench CSV** (`benchmark_test.go`): two new columns
   `worker_run_time_us` and `worker_spin_wait_time_us`, with matching
   cumulative accumulators and per-block averaging (`/ totalBlocks`), mirroring
   how `exec_time_us` is handled.

### Why summed-per-block (not per-worker or max)

Existing metrics already sum across the parallel dimension (per-tx times are
summed across txs/workers). Keeping the same convention means the new counters
compose with the others under the same "sum then average over blocks" reduction
the CSV already performs, and avoids inventing a second aggregation style. A
consumer wanting per-worker averages divides by the worker count, which is a CSV
column.

## Testing

- Existing executor unit/integration tests must keep passing (no behavior
  change; only added measurement).
- Add assertions where a deterministic-executor test already inspects a
  `RunResult`: `TotalWorkerRunTime > 0` for a non-empty block, and
  `TotalSpinWaitTime <= TotalWorkerRunTime`. For a single-worker run,
  spin-wait should be ~0 (one worker is always the least-gas worker, never
  waits on peers) — assert it is well below total run time rather than exactly
  zero, since `acquireNextTask` still spends a little time probing.
- `go build ./...` / `go vet` over the touched packages, and a smoke run of the
  microbench to confirm the CSV columns populate.

## Non-goals

- Per-worker breakdowns in `RunResult` (only block-level sums).
- Spin-wait attribution for `sequential-validate` / `block-stm` (their waits are
  structured differently; out of scope for this change).
- Distinguishing "yield" time from "scheduling-probe" time within
  `acquireNextTask`; the whole call is counted as spin-wait.
