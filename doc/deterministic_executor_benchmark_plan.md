# Deterministic Executor Benchmark Plan

## Goal

Expose the existing deterministic MVCC executor to the benchmark and re-execution test suites that already exist in the repo.

The implementation should stay simple:

- keep the current microbenchmark harness
- keep the current reexecute harness
- add deterministic executor selection to those entry points

This is not a request to build a new benchmark framework. The framework is already in place. The missing work is only wiring the deterministic executor into it so it can be selected and compared against the existing OCC path.

## Implementation Plan

### 1. Expose deterministic executor selection in microbenchmark

The microbenchmark harness already constructs `vm.Config` in:

- `tests/microbench/benchmark_test.go`
- `tests/microbench/buildVMConfig(...)`

and the mirrored file in:

- `Avax-pEVM-reexec/tests/microbench/benchmark_test.go`

Right now `buildVMConfig(...)` hardcodes the OCC-style executor:

- `blockexecutor.NewSequentialValidateExecutorFactory`

The first change should be to make executor selection explicit in the benchmark config rather than hardcoded in `buildVMConfig(...)`.

### 2. Add executor type to the microbenchmark config

The benchmark config should carry which executor to use.

The simplest approach is to add one field such as:

```go
ExecutorType string
```

with values like:

- `serial`
- `occ`
- `deterministic-mvcc`

Then `buildVMConfig(...)` can switch on that field and return the matching `ParallelExecutionType`.

The important point is that the benchmark scenario generator should not need a new code path for deterministic execution. It should only choose a different executor factory.

### 3. Keep serial as the zero-worker/default path

The current microbenchmark code already treats `NumWorkers == 0` as serial execution.

That behavior should remain unchanged.

So the benchmark selection logic becomes:

- `NumWorkers == 0` -> serial
- otherwise choose OCC or deterministic MVCC based on `ExecutorType`

This keeps the current benchmark flow intact.

### 4. Add deterministic executor cases to the microbenchmark scenario matrix

The scenario generator should include deterministic executor variants next to the existing OCC variants.

That means:

- keep existing serial scenarios
- keep existing OCC scenarios
- add deterministic MVCC scenarios with the same worker counts

The worker-count sweep can stay exactly the same. Only the executor factory changes.

### 5. Ensure benchmark output records executor type

Once the same harness runs multiple executor families, the output should identify which executor produced each row.

The simplest change is:

- include executor type in the benchmark scenario name
- include executor type as a CSV column if it is not already encoded cleanly enough in the row label

This keeps result comparison straightforward without redesigning the reporting pipeline.

### 6. Expose deterministic executor selection in reexecute

The reexecute harness already exists and drives blocks through a configured VM.

The needed change is to make the VM config used by reexecute capable of selecting:

- the existing OCC executor
- the deterministic MVCC executor

This should reuse the same `blockexecutor.Factory(...)` selection mechanism already used elsewhere in Coreth rather than introducing a separate executor switch just for reexecute.

### 7. Keep reexecute wiring at the VM-config boundary

The reexecute path should not need its own executor implementation logic.

The clean boundary is:

- parse executor choice from existing config / flags / test configuration
- map that choice to the desired `vm.Config.ParallelExecutionType`
- let the existing VM/block-processing path use that executor normally

This keeps reexecute as a consumer of executor selection, not an owner of executor behavior.

### 8. Reuse existing executor identifiers

Where possible, the benchmark and reexecute paths should reuse the existing executor naming already defined in `graft/coreth/core/parallel/blockexecutor/executor.go`.

In practice that means using the same deterministic executor identity already represented by:

- `ExecutorTypeDeterministicMVCC`
- `NewDeterministicMVCCExecutorFactory`

This avoids inventing a second naming scheme for the same executor.

### 9. Mirror changes in both repos where the harness is duplicated

The microbenchmark harness exists in both:

- `Avax-pEVM/tests/microbench`
- `Avax-pEVM-reexec/tests/microbench`

So executor-selection changes should be mirrored in both copies.

The same applies if the reexecute runner is maintained in both trees.

### 10. Keep the change narrow

This work should not:

- redesign the benchmark matrix
- add a new profiling framework
- change executor semantics
- change block construction rules

The only goal is to make the current benchmark and reexecute harnesses able to run the deterministic executor as an option.
