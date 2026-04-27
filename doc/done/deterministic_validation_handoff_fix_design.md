# Deterministic Validation Handoff Fix Design

## Status

Done. This document describes the scheduler change shipped for the deterministic MVCC executor. It does not replace the full design in `doc/done/deterministic_parallel_evm_design.md`; it narrows in on one scheduler race that had to be fixed to preserve determinism.

## Problem

The current deterministic executor can make a different task-selection decision depending on whether a peer worker has:

- already finished a neighboring execution task, or
- merely advanced its live gas far enough that the final ordering outcome is already implied

That difference is observable in the following shape:

- worker `A` finishes validating transaction `i`
- worker `B` is still executing transaction `i+1`
- `B`'s live gas has already advanced beyond `A`'s gas
- if `A` observes `i+1` as finished, it may chain directly into validating `i+1`
- if `A` observes `i+1` as not yet finished, it may instead schedule the next execution task

Those two outcomes are different, but they are separated only by timing of when `B` flips from "still executing" to "finished executing". That breaks determinism.

The same race exists in the mirrored direction after execution:

- worker `B` finishes executing transaction `i+1`
- worker `A` is still validating transaction `i`
- if `B` observes `i` as already validated, it may chain into validating `i+1`
- if `B` observes `i` as not yet validated, it may instead wait or allow another scheduling path

The core bug is that task availability is currently keyed too strongly to discrete task-completion state, even though worker gas already gives enough information to determine the eventual ordering frontier in some cases.

## Goal

Make task selection depend only on deterministic ordering information:

- per-worker gas clocks
- worker IDs for tie-breaking
- canonical transaction adjacency (`i-1`, `i`, `i+1`)
- recorded completion gas for execution and validation boundaries

It must not depend on whether another worker happens to finish a neighboring task just before or just after the current worker checks availability.

## Key Clarification

This design separates:

- validation eligibility
- post-task waiting and ownership

Validation eligibility remains strict:

- `validate(i)` may run only after `execute(i)` has finished
- `validate(i)` may run only after `validate(i-1)` has finished

Those prerequisites must hold regardless of which task the deciding worker just completed.

Live worker gas does not relax validation prerequisites. It is only used to make deterministic waiting and ownership decisions after a worker finishes its current task.

## Non-Goals

This document does not change:

- MVCC visibility rules
- validation semantics
- commit-version encoding
- per-worker gas accounting
- benchmark harness wiring

This document only changes how the deterministic scheduler decides whether the current worker should:

- take the next execution task, or
- chain into validating an adjacent already-executed transaction

## High-Level Fix

Replace the current "validation is chainable only if the next transaction is already `slotReady` at this instant" rule with a boundary-based wait rule.

Each worker, after finishing its current task, waits until one of two deterministic conditions becomes true.

## Validation Eligibility

The scheduler must treat `validate(i)` as eligible if and only if both of the following are true:

1. `execute(i)` has finished
2. `validate(i-1)` has finished

This rule is independent of:

- which worker executed `i`
- which worker validated `i-1`
- which task the deciding worker just completed
- whether a peer worker is currently ahead in live gas

The new handoff logic does not weaken eligibility. It only ensures that once eligibility becomes true, ownership of the validation task does not depend on a race between scheduler polls and neighboring task completion.

## Post-Task Waiting Policy

After a worker finishes a task, it should not immediately jump to the next action based on a single observation of whether a neighboring task is already `ready`.

Instead, it should wait until one of a small set of deterministic conditions becomes true. Those conditions determine whether the worker should:

- issue the next execution task, or
- continue along the canonical validation chain once that validation is eligible

### After Finishing Execution of Transaction `i`

Suppose worker `W` has just finished executing transaction `i`.

`W` waits until one of the following becomes true:

1. `W` is the worker with the least gas.
2. Transaction `i-1` has finished validation at a gas lower than or equal to `W`'s current gas.

Tie-breaking for gas comparisons is always:

1. lower gas first
2. on equal gas, lower worker ID first

When condition 1 becomes true:

- `W` claims the next execution task

When condition 2 becomes true:

- `W` validates transaction `i`

Interpretation:

- once `W` has finished executing `i`, the scheduler should not care whether the previous validation completed before or after `W` reached this wait point
- it should care only whether the predecessor validation frontier is now deterministically before `W` in gas order
- when condition 2 becomes true, `W` already knows both prerequisites for `validate(i)` hold:
  - `execute(i)` is done because `W` just finished it
  - `validate(i-1)` is done because that is exactly what condition 2 requires

### After Finishing Validation of Transaction `i`

Suppose worker `W` has just finished validating transaction `i`.

`W` waits until one of the following becomes true:

1. `W` is the worker with the least gas.
2. Transaction `i+1` has finished execution at a gas lower than or equal to `W`'s current gas.

Again, gas comparisons break ties by worker ID.

When condition 1 becomes true:

- `W` claims the next execution task

When condition 2 becomes true:

- `W` validates transaction `i+1`

Interpretation:

- once `W` has finished validating `i`, the scheduler should not care whether the neighboring execution task flips to "done" just before or just after one particular poll
- if successor execution is already deterministically before or equal to `W`, then `W` already knows the next validation belongs on its current chain
- in that case, `W` may immediately continue into `validate(i+1)` without waiting to become least-gas first

This is the key symmetry in the design:

- after execution, a worker may wait to validate its own just-executed transaction once predecessor validation has completed
- after validation, a worker may continue into validating the successor once successor execution has completed at a position before or equal to the worker's current position

### Why The Inequalities Differ

The direction of the comparison is intentional:

- execution of `i` waits for predecessor validation `i-1` to be before it
- post-validation waiting observes successor execution `i+1` to decide whether the current worker should continue the validation chain immediately

This encodes the canonical dependency chain:

- `validate(i)` depends on `execute(i)` and `validate(i-1)`
- `execute(next)` is independent work that may continue when its worker is earlier in the deterministic order

## Ordering Rule

We compare worker positions using one packed `uint64`:

- `workerPosition = gas concatenated with workerID`

This uses the same idea as the version encoding already used elsewhere in the deterministic executor:

- higher bits carry gas
- lower bits carry worker ID

Plain integer comparison therefore preserves:

1. lower gas first
2. on equal gas, lower worker ID first

The scheduler should reason about neighboring task boundaries using that same packed ordering.

## Required Recorded State

The current scheduler knows:

- worker gas
- execution slot state (`idle`, `claimed`, `ready`)
- next validation index

That is not enough for this fix. The executor must also record deterministic task-boundary metadata.

For this fix, the scheduler does not need to distinguish:

- not yet executed
- currently executing

Those can both remain under `slotIdle`.

The current slot meanings should be treated as:

- `slotReady`: execution finished and the transaction is ready to be validated
- `slotClaimed`: some worker is currently validating the transaction
- `slotIdle`: any other state

The missing state is:

- `slotCommitted`: validation finished and the transaction has been committed

In addition to slot state, each transaction should record two packed worker positions:

- `execEndPos[i]`
- `commitEndPos[i]`

Meaning:

- `execEndPos[i]` is the worker position when execution of `i` finished
- `commitEndPos[i]` is the worker position when validation/commit of `i` finished

That is enough for the scheduler to answer the questions it actually cares about:

- is transaction `i` ready to be validated?
  - `slotState[i] == slotReady`
- has predecessor validation finished?
  - `i == 0` or `slotState[i-1] == slotCommitted`
- was predecessor validation deterministically earlier than my current position?
  - compare `commitEndPos[i-1]` with my current packed worker position
- after a worker wins the least-gas race, should it still validate instead of taking a new execution task?
  - if the worker most recently executed `i`, re-check whether `i-1` is committed and `commitEndPos[i-1]` is lower than the worker's current position
  - if the worker most recently validated `i`, re-check whether `i+1` is ready and `execEndPos[i+1]` is lower than the worker's current position

## Scheduler Rules

### Rule 1: Finishing A Task Does Not Immediately Force The Next Choice

Today the executor effectively does:

- commit `i`
- if `i+1` is already ready, immediately claim validation of `i+1`
- otherwise return to the general scheduling loop

That immediate handoff is the source of the race.

Instead, after finishing either execution or validation, a worker enters a deterministic wait state tied to neighboring boundary conditions.

### Rule 2: Boundary State Must Be Published Before State Visibility

For a given transaction, boundary position must be written before the corresponding slot state is updated.

Examples:

- write `execEndPos[i]` before publishing `slotReady`
- write `commitEndPos[i]` before publishing `slotCommitted`

This prevents other workers from ever observing a state transition without also being able to read the boundary data that justifies it.

### Rule 3: Neighboring Boundary State Is Sufficient

The scheduler should not need a global "validation became claimable right now" event.

Instead:

- execution workers watch predecessor-validation completion position
- post-validation workers return to ordinary least-gas execution scheduling, but must re-check adjacent validation availability once they win that least-gas wait

If the ordering condition is satisfied, the worker may proceed even if the neighbor completed earlier and no explicit handoff event was emitted.

### Rule 4: The Least-Gas Worker Still Owns Next Execution, Subject To A Final Validation Re-Check

The existing principle remains:

- the worker with the least gas is the one allowed to issue the next execution task

The new rule does not remove that.

It adds only the second deterministic branch:

- after execution, a worker may validate its own transaction once predecessor validation is deterministically before it
- after validation, a worker may validate the successor once successor execution is deterministically before or equal to it

However, after a worker observes that it is currently least-gas, it must perform one final validation-availability re-check before actually claiming a new execution task.

That re-check is necessary because the worker may win the least-gas race before observing a nearby validation task become available, even though by design that validation should belong to it.

Re-check rules:

- if the worker most recently executed transaction `i`:
  - re-check whether `i` is ready to validate
  - re-check whether `i-1` is committed
  - re-check whether `commitEndPos[i-1]` is lower than the worker's current position
  - if so, validate `i` instead of taking a new execution task

- if the worker most recently validated transaction `i`:
  - re-check whether `i+1` is ready to validate
  - re-check whether `execEndPos[i+1]` is lower than or equal to the worker's current position
  - if so, validate `i+1` instead of taking a new execution task

### Rule 5: No Decision Should Depend On An Instantaneous `slotReady` Observation

Whether transaction `i+1` is observed as ready at one exact scheduler poll must not change the eventual owner of `validate(i+1)`.

Likewise, whether `validate(i-1)` is observed as finished at one exact scheduler poll must not change the eventual owner of `validate(i)`.

The scheduler may still use execution-state flags to ensure prerequisites are complete, but final ownership must be determined by recorded boundary positions, not by timing of a single readiness transition.

## Example: Race From The Current Test

Consider the failing regression case:

- worker `A` executes and validates transaction `1`
- worker `B` executes transaction `2`
- `B` advances to a higher live gas than `A`

Under the new rule:

- after `A` finishes validating `1`, `A` waits for either:
  - `A` to become the least-gas worker
- after `A` becomes least-gas, it must still re-check whether `2` has become ready for validation with `execEndPos[2]` lower than `A`'s current position
- if that re-check succeeds, `A` validates `2`
- otherwise `A` claims the next execution task

Symmetrically:

- after `B` finishes executing `2`, `B` waits for either:
  - `B` to become the least-gas worker, or
  - transaction `1` to have a validation boundary strictly before `B`
- once `A` finishes validating `1`, that condition becomes true regardless of whether `A` finished just before or just after `B` finished executing `2`
- because `execute(2)` is already done on `B`, and `validate(1)` is now done on `A`, the prerequisites for `validate(2)` now hold
- therefore `B` validates `2` in either timing arrangement

This removes the race because the owner of `validate(2)` is determined by boundary ordering, not by whether `A` happened to see `2` become ready at one instant.

## Implementation Direction

The implementation should stay local to `graft/coreth/core/parallel/blockexecutor/deterministic_executor.go` unless a small helper abstraction makes the code clearer.

### 1. Extend Slot State With A Committed State

The deterministic path should keep the current slot interpretation:

- `slotReady` means ready to validate
- `slotClaimed` means currently being validated
- `slotIdle` covers not-yet-executed, currently-executing, and all other non-ready states

Add one new slot state:

- `slotCommitted`

That gives the scheduler the one missing fact it needs:

- whether `validate(i-1)` has already completed

### 2. Record Packed End Positions Per Transaction

For each transaction, record:

- execution-end position
- commit-end position

These should be packed `uint64` values that concatenate:

- worker gas
- worker ID

This should be used consistently for:

- predecessor-validation ordering
- any worker-position comparisons that need tie-breaking by worker ID

### 3. Split The Current Worker Loop Into Explicit Post-Execution And Post-Commit Wait Paths

Instead of using:

- global `waitForWorkerTurn(...)`
- special-case immediate `runValidationChain(...)`

the deterministic executor should gain explicit logic for:

- after execution finishes, wait for `min-gas exec` or `validate self`
- after commit finishes, wait for `min-gas exec`, then re-check whether successor validation should be taken before issuing a new execution task

The implementation may still keep helper functions, but the scheduler state machine should reflect these two cases directly.

### 4. Keep Validation/Re-Execution Semantics Unchanged

This change should not alter:

- how validation snapshots are sampled
- how failed validation triggers re-execution
- how commit versions are chosen

Only the ownership and timing of who proceeds to which next task should change.

### 4. Preserve Existing Canonical Validation Order

The executor must still preserve:

- `validate(i-1)` before `validate(i)`

This design changes ownership, not canonical validation sequence.

## Suggested Implementation Steps

### Phase 1: Add Regression Coverage

Keep the failing regression test that demonstrates:

- the same logical scenario currently yields different validation owners based only on peer completion timing

That test should pass after this scheduler change and should remain as a guardrail.

### Phase 2: Add Slot And Position Recording

Add:

- `slotCommitted`
- execution end position recording
- commit end position recording

Tests to add:

- execution end position is recorded once per execution attempt
- commit end position is recorded once per successful commit
- packed worker-position comparison breaks gas ties by worker ID

### Phase 3: Refactor Scheduler Decision Points

Replace the current immediate handoff logic with explicit waiting logic for:

- post-execution decisions
- post-validation decisions

Tests to add:

- after finishing execution, a worker validates its own transaction once predecessor validation is deterministically earlier
- after commit, a worker returns to the ordinary least-gas execution rule
- if the worker becomes least-gas first, it issues the next execution task instead

### Phase 4: Re-Run Existing Deterministic Executor Coverage

Re-check existing tests for:

- min-gas gating
- validation chaining
- re-execution snapshot refresh
- monotonic commit versions
- current owner-preservation expectations

Some existing tests may need to be updated if they currently encode the old immediate-handoff rule instead of the new boundary-ordering rule.

## Design Note

### No Successor-Owner Tracking Is Required

This design does not require the scheduler to know which worker is currently executing `i+1`.

After a worker commits `i`, if it does not immediately take another validation task, it simply returns to the ordinary least-gas execution rule.

That least-gas rule already compares the worker against all other workers, including whichever worker is executing `i+1`.

So the scheduler only needs:

- slot state
- execution end position
- commit end position

It does not need:

- a separate execution-owner field for in-flight transactions
- special successor-ownership tracking

### Should The Design Allow Immediate Same-Worker Handoff As An Optimization?

Yes, but only if the same boundary-ordering checks are satisfied.

The optimization is acceptable:

- current worker finishes a task
- current worker immediately notices the deterministic condition is already true
- current worker takes the next allowed task without returning to a broader polling loop

What must not happen is:

- current worker taking the next task only because it observed a transient ready flag before another worker did

## Concrete Implementation Plan

This section maps the design onto the current `graft/coreth/core/parallel/blockexecutor/deterministic_executor.go` structure.

### 1. Add Packed Worker-Position Helpers

The deterministic path should introduce one small helper near the top of `deterministic_executor.go`:

```go
func workerPositionForGas(workerGas uint64, workerID int) uint64
```

This helper should pack:

- worker gas
- worker ID

into one comparable `uint64`.

Because gas is placed in the higher bits and worker ID in the lower bits, plain integer comparison preserves the intended ordering rule.

### 2. Extend `DeterministicExecutor` State

Today `DeterministicExecutor` stores:

- `cfg`
- `core`
- `txExecState`
- `txExecData`

Proposed additions:

```go
txExecEndPos   []atomic.Uint64
txCommitEndPos []atomic.Uint64
```

Also extend the slot-state constants with:

- `slotCommitted`

Initialization changes in `newDeterministicExecutor(...)`:

- allocate `txExecEndPos` and `txCommitEndPos` at `core.txCount()`
- initialize the new slot-state array exactly as today, with the default zero value still meaning `slotIdle`

### 3. Publish Execution And Commit Positions At Stable Points

Today the worker loop does this after execution:

- store `txExecData`
- possibly enter `runValidationChain(...)`
- otherwise mark `slotReady`

Proposed replacement:

- after `executeTx(...)` returns, record `txExecEndPos[i]`
- store `txExecData`
- mark `slotReady`
- then enter an explicit post-execution wait path

After `commitTx(...)` succeeds:

- record `txCommitEndPos[i]`
- set `slotCommitted`
- advance `nextValidateToCommit`
- return to ordinary least-gas execution scheduling

### 4. Break `runValidationChain(...)` Into Smaller Scheduler Steps

The current file has:

- `waitForWorkerTurn(...)`
- `waitForValidationTurn(...)`
- `workerCanSchedule(...)`

For this design, `runValidationChain(...)` should be refactored so the decision points are explicit.

Suggested split:

- `runValidationAttempt(...)`
- `commitValidatedTx(...)`
- `runAfterExecution(...)`

Suggested responsibilities:

- `runValidationAttempt(...)`
  - validate using current worker gas
  - if validation fails, re-execute and retry
  - return the final execution data plus commit version

- `commitValidatedTx(...)`
  - commit
  - clear `txExecData`
  - release execution data
  - record `txCommitEndPos[i]`
  - set `slotCommitted` only after the boundary write is visible
  - advance `nextValidateToCommit`

- `runAfterExecution(...)`
  - wait until either:
    - current worker is least-gas and can issue the next execution task
    - predecessor has committed earlier than the current worker position
  - if predecessor condition wins, claim validation of `i`
  - validate and commit
  - if least-gas wins first, perform one final validation re-check before actually claiming a new execution task

- `runAfterCommit(...)`
  - wait until either successor validation is immediately available for this worker or the current worker becomes least-gas
  - if successor validation is available and `execEndPos[i+1]` is lower than or equal to the current worker position, claim validation of `i+1`
  - otherwise, once least-gas is won, re-check successor validation before claiming a new execution task

### 5. Add Explicit Wait Helpers For The New Predicates

The main new predicate is:

- "is predecessor validation complete and deterministically earlier than me?"

Proposed helpers:

- `workerCanSchedule(...)` can stay as the least-gas helper
- add:
  - `workerPositionForGas(workerGas, workerID)`
  - `predecessorCommittedBefore(workerID, txIndex) (bool, error)`
  - `successorReadyBefore(workerID, txIndex) (bool, error)`
  - `waitAfterExecution(...)`
  - `waitAfterCommit(...)`

Suggested semantics:

- `predecessorCommittedBefore(...)`:
  - if `txIndex == 0`, return `true`
  - otherwise require `txExecState[txIndex-1] == slotCommitted`
  - compare `txCommitEndPos[txIndex-1]` with the current worker position
  - return `true` if predecessor commit position is earlier than or equal to the current worker position

- `successorReadyBefore(...)`:
  - if `txIndex + 1 >= txCount`, return `false`
  - require `txExecState[txIndex+1] == slotReady`
  - compare `txExecEndPos[txIndex+1]` with the current worker position
  - return `true` if successor execution position is earlier than or equal to the current worker position

### 6. Keep `nextValidateToCommit`, But Narrow Its Role

The current implementation uses `nextValidateToCommit` for both:

- canonical validation order
- implicit handoff ownership

After this change it should only mean:

- the next transaction index whose validation may commit canonically

It should no longer be used as the signal that a worker should immediately capture validation of the next transaction.

Concrete code change:

- retain `nextValidateToCommit` in `Run(...)`
- keep the final completion check based on it
- remove scheduler branching that assumes `nextValidateToCommit == issued` implies immediate same-worker validation

### 7. Update Tests Alongside The Refactor

Concrete test changes in `executor_test.go`:

- keep `TestDeterministicExecutorValidationOwnershipDoesNotDependOnPeerExecutionCompletion`
- add a unit test for packed worker-position comparison, including equal-gas tie-break by worker ID
- add a test where predecessor validation finishes later in wall-clock time but still deterministically earlier in worker position, and confirm the executor validates `i` on the execution worker
- add a test that committed predecessors are recognized via `slotCommitted`, not by instantaneous `slotReady` observation
- add a test that a worker which becomes least-gas still re-checks adjacent validation availability before claiming a new execution task

Some existing tests will likely need renaming or expectation updates:

- tests that currently assume "validation chains on the current worker if `slotReady` is observed immediately" should instead assert the new boundary-ordering behavior

### 8. Expected File-Level Diff

If we follow this plan, the main code changes should be confined to:

- `graft/coreth/core/parallel/blockexecutor/deterministic_executor.go`
- `graft/coreth/core/parallel/blockexecutor/executor_test.go`

The runtime layer in `runtime_state.go` should not need semantic changes for this fix.

## Expected Outcome

After this change:

- validation ownership will no longer depend on whether a peer worker finished a neighboring task just before or just after a scheduler poll
- the deterministic executor will make the same task-selection decision in both timing arrangements from the current failing regression test
- validation eligibility will still depend only on completed prerequisite boundaries
- scheduler behavior will be driven by deterministic boundary ordering rather than instantaneous readiness races
