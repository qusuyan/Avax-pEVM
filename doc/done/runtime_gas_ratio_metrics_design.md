# Runtime/Gas Ratio Metrics Design

## Status

Draft. This document describes how to record the relationship between scheduler-visible gas consumption and wall-clock time for deterministic parallel execution.

This is an observability-only design. It must not change consensus gas, receipt gas, block gas admission, worker scheduling, transaction execution semantics, or validation/commit correctness.

## Problem

The deterministic executor uses worker EVM top-level gas as its scheduling clock. Recent work has tried to make that clock better reflect time spent on execution and validation tasks, but we do not yet expose phase-specific metrics that show whether gas consumption and wall-clock runtime actually line up.

The code already has some of the raw inputs:

- `DeterministicExecutor.runExecutionTask` samples worker gas before and after `executeTx`
- `DeterministicExecutor.runValidationTask` samples worker gas before `validateTx`, after validation/reexecution, and after `commitTx`
- time spent during first speculative execution
- time spent during reexecution
- task boundaries around read-set validation and write-set commit

The missing piece is to make those samples phase-specific where needed, return phase-specific gas/time ratios, and add explicit timings for read-set validation and transaction write-set commit.

The metric should not collapse these phases into one aggregate ratio. A single combined ratio would hide exactly the differences we need to study: speculative execution can correlate with gas differently from read-set validation, reexecution, and write-set commit.

## Goal

Record four separate gas/runtime ratios:

1. first speculative execution
2. read-set validation
3. reexecution
4. committing the transaction write set

Also report two additional task timings:

- read-set validation time
- transaction write-set commit time

These should flow through:

1. `blockexecutor.RunResult`
2. `StateProcessor.processParallel`
3. chain metrics in `blockchain.go`
4. block timing / metric reporting

Sequential-validation and other executors are out of scope for ratio accuracy. They may return nil/zero values for the new fields.

## Current Code State

This section records what is now in place in the current code.

### Already in Place

`blockexecutor.RunResult` currently carries:

```go
type RunResult struct {
    Receipts                   types.Receipts
    FirstExecutionTimes        []time.Duration
    FirstExecFinish            time.Duration
    ReexecutionTimes           []time.Duration
    ReexecCounts               []int64
    ReadSetValidationTimes     []time.Duration
    WriteSetCommitTimes        []time.Duration
    FirstExecutionGasRatios    []float64
    ReadSetValidationGasRatios []float64
    ReexecutionGasRatios       []float64
    WriteSetCommitGasRatios    []float64
}
```

`DeterministicExecutor.Run` fills those fields from `slotDurations`.

`slotDurations` currently carries:

```go
type slotDurations struct {
    firstExecution         time.Duration
    firstExecutionFinish   time.Duration
    readSetValidation      time.Duration
    reExecution            time.Duration
    writeSetCommit         time.Duration
    reExecCount            int64
    firstExecutionRatio    float64
    readSetValidationRatio float64
    reExecutionRatio       float64
    writeSetCommitRatio    float64
}
```

`DeterministicExecutor.runExecutionTask` already:

- samples worker gas before execution
- times first speculative execution
- samples worker gas after execution for `execCompletionPos`
- records `firstExecution`, `firstExecutionFinish`, and `firstExecutionRatio`

`DeterministicExecutor.runValidationTask` already:

- samples worker gas before `validateTx`
- runs read-set validation through `executorCore.validateTx`
- times read-set validation and records `readSetValidation`/`readSetValidationRatio`
- optionally times reexecution and records `reExecution`/`reExecCount`/`reExecutionRatio`
- samples worker gas after validation and optional reexecution, before write-set commit
- runs `executorCore.commitTx`
- times the deterministic write-set commit path around `executorCore.commitTx` and records `writeSetCommit`/`writeSetCommitRatio`
- samples worker gas after commit for `commitCompletionPos`

`executorCore.workerGasConsumed` exposes the worker EVM's `TopLevelGasConsumed`.

`executorCore.AddTopLevelGas` implements `parallel.WorkerGasMeter`, and `newExecutorCore` binds that meter into block-state implementations that satisfy `parallel.WorkerGasBindable`.

`stateAccessGasMeter.chargeValidationRead` already charges scheduler-visible worker gas for validation reads when a pricer and meter are installed.

`stateAccessGasMeter.chargeCommitLifecycle`, `chargeCommitWrite`, `chargeCommitLog`, and `chargeCommitPreimage` currently do not charge worker gas. This is intentional to avoid partial write-set visibility issues; see `doc/done/commit_end_version_write_gas_design.md`.

`StateProcessor.processParallel` already aggregates:

- first execution time into `txFirstExecutionTimer`
- reexecution time into `txReexecutionTimer`
- reexecution count into `txReexecutionCounter`
- read-set validation time into `txReadSetValidationTimer`
- write-set commit time into `txWriteSetCommitTimer`
- each phase-specific gas/time ratio into its matching float64 counter
- first execution time for transactions that reexecute into `txReexecutionFirstExecTimer`
- maximum first execution finish time into `txFistExecFinishTimer`

`blockchain.go` defines counters for first execution, read-set validation, reexecution, write-set commit, reexecution count, reexecution-first-execution time, first execution finish time, and the four phase-specific gas/time ratios.

The per-block timing logger reports phase-specific average ratios and the new read-set validation/write-set commit timing columns.

`ReportStats` returns the new timing counters and ratio sums for microbench reporting.

### Missing

No metric-collection pieces from this design are intentionally left unimplemented.

The write-set commit ratio is expected to remain zero while the commit gas hooks are no-ops. That reflects current scheduler accounting policy rather than missing metric plumbing.

## Non-Goals

This design does not:

- change Ethereum or Avalanche gas semantics
- change receipt `GasUsed` or `CumulativeGasUsed`
- charge users for validation, reexecution, or commit work
- change block gas limit admission
- change deterministic task ordering
- require sequential-validation or sequential executors to implement these fields
- replace existing first execution, reexecution, trie, block validation, or commit metrics
- maintain one aggregate gas/runtime ratio across execution, validation, reexecution, and commit

## Units

Each ratio is:

```text
ratio = scheduler_visible_worker_gas_delta / duration_ns
```

The value is `float64` because the ratio may be fractional.

If dashboards want gas per second, they can multiply by `1e9`. The raw metric should remain gas per nanosecond so it matches the timer counters already recorded in nanoseconds.

## RunResult Fields

Extend `blockexecutor.RunResult` with phase-specific timings and ratios:

```go
type RunResult struct {
    Receipts            types.Receipts
    FirstExecutionTimes []time.Duration
    FirstExecFinish     time.Duration
    ReexecutionTimes    []time.Duration
    ReexecCounts        []int64

    ReadSetValidationTimes []time.Duration
    WriteSetCommitTimes    []time.Duration

    FirstExecutionGasRatios    []float64
    ReadSetValidationGasRatios []float64
    ReexecutionGasRatios       []float64
    WriteSetCommitGasRatios    []float64
}
```

Each slice is indexed by transaction index.

For deterministic MVCC:

- every transaction should have a first execution ratio
- every transaction should have a read-set validation time and ratio
- transactions that do not reexecute should have reexecution time and ratio set to zero
- every transaction should have a write-set commit time
- write-set commit ratio may be zero when commit does not advance worker gas, but write-set commit time should still be reported

There should be no `RuntimeGasRatios`, `TotalGasRatio`, or similar field that adds these phases together. Aggregation should stay phase-specific all the way through metrics and reporting.

For other executors:

- new slices may be nil
- the state processor should handle missing slices defensively

## Ratio Helper

Use one helper for all phases:

```go
func runtimeGasRatio(gasDelta uint64, duration time.Duration) float64 {
    if duration <= 0 {
        return 0
    }
    return float64(gasDelta) / float64(duration.Nanoseconds())
}
```

This avoids `Inf` or `NaN` if a task duration is zero.

## Deterministic Executor Collection

Extend `slotDurations` in `deterministic_executor.go` to carry the extra timings and ratios until `RunResult` is assembled:

```go
type slotDurations struct {
    firstExecution       time.Duration
    firstExecutionFinish time.Duration
    readSetValidation   time.Duration
    reExecution          time.Duration
    writeSetCommit      time.Duration
    reExecCount          int64

    firstExecutionRatio    float64
    readSetValidationRatio float64
    reExecutionRatio       float64
    writeSetCommitRatio    float64
}
```

The existing `slotDurations` type is shared with sequential-validation, so adding fields there is acceptable as long as only deterministic MVCC populates the new values.

## First Speculative Execution

In `runExecutionTask`:

1. sample `executionStartGas` from `workerGasConsumed(workerID)`
2. start the timer
3. run `executeTx`
4. compute `firstExecutionDuration`
5. sample `executionEndGas`
6. store `firstExecutionDuration`
7. store `runtimeGasRatio(executionEndGas-executionStartGas, firstExecutionDuration)`

This ratio covers only the first speculative execution attempt. It should not include later read-set validation, reexecution, or write-set commit.

## Read-Set Validation

In `runValidationTask`, around `validateTx` only:

1. sample `validationStartGas`
2. start the read-set validation timer
3. run `validateTx`
4. compute `readSetValidationDuration`
5. sample `validationEndGas`
6. store `readSetValidationDuration`
7. store `runtimeGasRatio(validationEndGas-validationStartGas, readSetValidationDuration)`

This isolates read-set validation from reexecution and write-set commit. That separation matters because validation gas is charged by validation read accounting, while reexecution gas comes from running the transaction again.

## Reexecution

If read-set validation fails:

1. sample `reexecutionStartGas` after validation has completed
2. start the reexecution timer
3. run `executeTx` for reexecution
4. compute `reexecutionDuration`
5. sample `reexecutionEndGas`
6. store `reexecutionDuration`
7. increment `reExecCount`
8. store `runtimeGasRatio(reexecutionEndGas-reexecutionStartGas, reexecutionDuration)`

If validation succeeds, leave reexecution time, count, and ratio at zero.

## Write-Set Commit

Around `executorCore.commitTx` in `DeterministicExecutor.runValidationTask`:

1. sample `writeSetCommitStartGas`
2. start the write-set commit timer
3. run `commitTx`
4. compute `writeSetCommitDuration`
5. sample `writeSetCommitEndGas`
6. store `writeSetCommitDuration`
7. store `runtimeGasRatio(writeSetCommitEndGas-writeSetCommitStartGas, writeSetCommitDuration)`

Current deterministic write-set commit may deliberately charge zero worker gas. In that case the write-set commit ratio will be zero while write-set commit time is non-zero. That is useful: it makes commit work visible as time that is not currently represented in the scheduler gas clock.

The existing commit completion position should continue to use the post-commit worker gas sample, as it does today.

## Metrics

Add metrics in `blockchain.go` near the existing transaction execution counters.

Timing counters:

```go
txReadSetValidationTimer = metrics.GetOrRegisterCounter("chain/txs/validations/readset", nil)
txWriteSetCommitTimer    = metrics.GetOrRegisterCounter("chain/txs/commits/writeset", nil)
```

Ratio counters:

```go
txFirstExecutionGasRatioCounter    = metrics.GetOrRegisterCounterFloat64("chain/txs/gas-ratio/first-execution", nil)
txReadSetValidationGasRatioCounter = metrics.GetOrRegisterCounterFloat64("chain/txs/gas-ratio/readset-validation", nil)
txReexecutionGasRatioCounter       = metrics.GetOrRegisterCounterFloat64("chain/txs/gas-ratio/reexecution", nil)
txWriteSetCommitGasRatioCounter    = metrics.GetOrRegisterCounterFloat64("chain/txs/gas-ratio/commit-writeset", nil)
```

Each counter aggregates only its own phase. Do not add a metric that sums all four ratios together.

## State Processor Aggregation

In `StateProcessor.processParallel`, extend the existing per-transaction loop that already aggregates first execution and reexecution metrics.

For each transaction index `i`:

- increment `txReadSetValidationTimer` if `i < len(result.ReadSetValidationTimes)`
- increment `txWriteSetCommitTimer` if `i < len(result.WriteSetCommitTimes)`
- increment each ratio counter if the corresponding slice contains `i`

The loop should tolerate nil or short slices because non-deterministic executors do not need to populate these fields.

## Reporting

When reporting block-level metrics, report average ratios separately for each phase.

For a block with `N` transactions:

```text
avg_first_execution_ratio    = first_execution_ratio_sum_delta / N
avg_readset_validation_ratio = readset_validation_ratio_sum_delta / N
avg_reexecution_ratio        = reexecution_ratio_sum_delta / reexecution_count
avg_write_set_commit_ratio   = write_set_commit_ratio_sum_delta / N
```

If the denominator is zero, report `0`.

The reexecution denominator should be `reexecution_count`, not transaction count, because only failed validations perform reexecution. This keeps the metric from being diluted by transactions that never entered the phase.

The block timing logger should add CSV columns for:

- `readset_validation_time_ns`
- `write_set_commit_time_ns`
- `avg_first_execution_gas_ratio`
- `avg_readset_validation_gas_ratio`
- `avg_reexecution_gas_ratio`
- `avg_write_set_commit_gas_ratio`

The existing broad `validation_time_ns` and `commit_time_ns` columns should remain unchanged because they measure larger block-processing phases.

## ReportStats

If `ReportStats` is used by benchmarks, extend it only if the benchmark output needs the new values. Otherwise, the metrics can still be exported through the registered counters and the block timing CSV.

If extended, prefer returning a struct over continuing to grow the positional return list. The current long tuple is already easy to misuse.

## Interpretation

High ratio:

- the phase consumed more scheduler gas per nanosecond
- gas is advancing faster than wall-clock time

Low ratio:

- the phase took more time per unit of scheduler gas
- gas may be underrepresenting that phase's wall-clock cost

Particularly useful cases:

- validation-heavy blocks
- workloads with reexecution
- write-heavy workloads where write-set commit time is non-zero but write-set commit gas ratio is zero
- before/after comparisons for worker-gas accounting changes

## Implementation Checklist

1. Add timing and ratio fields to `RunResult`.
2. Extend `slotDurations` with read-set validation time, write-set commit time, and four ratio fields.
3. Measure first speculative execution gas/time ratio in `runExecutionTask`.
4. Measure read-set validation gas/time ratio around `validateTx`.
5. Measure reexecution gas/time ratio only when reexecution occurs.
6. Measure write-set commit gas/time ratio around `commitTx`.
7. Return all deterministic timings and ratios from `DeterministicExecutor.Run`.
8. Add timing counters and float64 ratio counters in `blockchain.go`.
9. Aggregate the new fields in `StateProcessor.processParallel`.
10. Update block timing reporting with phase-specific average ratios.
11. Leave sequential-validation and other executors functionally unchanged.
