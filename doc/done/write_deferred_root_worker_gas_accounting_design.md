# Deferred-Root Write Worker-Gas Accounting Design

## Status

Draft. This document refines `doc/done/validation_commit_worker_gas_accounting_design.md` for write-heavy transactions.

The existing implementation makes deterministic validation visible to the scheduler, but it still treats write opcode gas as if it corresponded to time spent during block execution. For `SSTORE`, `CREATE`, and `SELFDESTRUCT`, some of the gas cost represents work that is paid later when the updated trie/Merkle root is computed during block validation and commit. That later work is important for end-to-end block processing, but it is not part of the block execution phase we are trying to schedule.

Deterministic write-set commit gas is intentionally out of scope for this step. Charging gas while `CommitTxn` is publishing a write set can make a later-gas transaction observe a snapshot that should include the committing transaction before all of that transaction's writes are visible. For now, deterministic commit writes, logs, and preimages should not advance worker gas. The follow-up end-version design is tracked in `doc/done/commit_end_version_write_gas_design.md`.

Follow-up questions that are intentionally outside this first implementation are tracked in `doc/write_gas_accounting_open_questions.md`.

## Problem

The deterministic executor schedules workers by each worker EVM's cumulative top-level gas. That signal should approximate time spent in block execution and deterministic validation. It should not currently include deterministic write-set commit work because commit publishes state incrementally.

For reads, EVM gas is a reasonable proxy for execution time:

- `SLOAD` usually performs state lookup work during transaction execution.
- validation re-reads happen during deterministic validation.
- those reads are part of the block execution path we care about scheduling.

For writes, the relationship is weaker:

- `SSTORE` during execution mostly records the new value into the transaction or state journal.
- `CREATE` during execution records lifecycle, nonce, code, code-hash, balance, and storage effects.
- `SELFDESTRUCT` during execution records lifecycle and balance effects.
- the expensive persistent trie update and updated Merkle root computation happen later, during block validation and commit, after transaction execution and deterministic commit have completed.

If the scheduler charges writes using full opcode gas during execution, it imports gas that corresponds to later block validation/commit work into the block-execution worker clock. That can make write-heavy workers look slower than they are during execution and can reduce scheduling quality.

## Goal

Charge write operations according to the work performed in the phase that is currently running.

Concretely:

- during transaction execution, `SSTORE`, `CREATE`, and `SELFDESTRUCT` should advance worker gas by an execution-phase write cost, not by their full consensus gas cost
- during deterministic commit, storage writes, lifecycle changes, logs, and preimages should not advance worker gas until a commit-end-version publication design is implemented
- trie hashing, updated root computation, and trie database commit work performed later during block validation/commit should not be charged to deterministic worker gas
- receipt gas, block gas admission, sender fee charging, and consensus execution semantics must remain unchanged

The intended scheduler signal is:

```text
worker gas ~= work done during block execution
```

not:

```text
worker gas ~= consensus gas including costs that correspond to later block validation/commit work
```

## Non-Goals

This design does not try to:

- change Ethereum/C-Chain gas semantics
- change receipt `GasUsed`
- change block gas limit admission
- make write-heavy transactions cheaper for users
- schedule or parallelize later root computation
- account for trie database commit time in deterministic executor worker ordering
- perfectly model every micro-cost inside `StateDB.Commit`

Root hashing and trie commit time should remain measured by existing block/state metrics, not folded into the deterministic scheduler clock for block execution.

## Core Distinction

We need four separate accounting concepts:

| Concept | Purpose | User-visible? | Scheduler-visible? |
| --- | --- | --- | --- |
| Consensus gas | EVM/block validity, fees, receipts | Yes | Not directly |
| Execution scheduler gas | Worker progress while executing opcodes | No | Yes |
| Commit scheduler gas | Worker progress while applying deterministic write sets | No | No, deferred |
| Later root/writeback cost | Updated Merkle root and trie/database commit during block validation/commit | No | No, for this design |

The current implementation partially separates the first two by using worker EVM top-level gas, but the worker gas still follows ordinary gas too closely for write opcodes. The next step is to make write-op scheduler gas phase-aware.

## High-Level Approach

Keep the existing consensus gas accounting path intact, but make the worker scheduler clock a separate top-level gas signal.

During EVM execution, each opcode should continue to charge ordinary gas exactly as it does today. In addition, the EVM should record how much of that opcode should advance `topLevelGasUsed`, the scheduler-facing gas clock exposed by `TopLevelGasConsumed()`.

For most opcodes:

```text
topLevelGasUsed increment = ordinary opcode gas consumed
```

For write opcodes:

```text
topLevelGasUsed increment = write scheduler cost
```

The write scheduler cost should be installed for `SSTORE`, `CREATE`, `CREATE2`, and `SELFDESTRUCT`. It should represent the execution-time work we care about scheduling, excluding the part of ordinary gas that corresponds to later trie/root work.

During deterministic commit, do not charge worker gas. The existing commit charge helper call sites may remain as no-ops for now, but they must not advance `topLevelGasUsed` while write-set publication is in progress.

This keeps the implementation small:

- EVM gas-left, refunds, receipts, and block admission stay unchanged
- `topLevelGasUsed` becomes the scheduler signal and may differ from ordinary gas for write opcodes
- validation-read gas accounting remains scheduler-visible
- commit write/log/preimage gas accounting is deferred to `doc/done/commit_end_version_write_gas_design.md`
- deterministic executor scheduling logic remains unchanged

## Transaction Execution Accounting

During transaction execution, worker gas should keep tracking ordinary opcode work for non-write operations. Write operations are the exception.

### Default Rule

For opcodes that are not `SSTORE`, `CREATE`, or `SELFDESTRUCT`:

- keep the current scheduler behavior
- scheduler gas can continue to mirror the gas charged by the interpreter
- dynamic read costs such as `SLOAD` remain scheduler-visible because their work happens during execution

### `SSTORE`

Consensus gas must still be computed exactly as today because it affects validity, refunds, and receipts.

Scheduler gas should instead charge only for the execution-phase work:

- stack/key/value handling
- warm/cold access bookkeeping if performed during execution
- updating the transaction state's write set or state journal
- any immediate in-memory metadata updates

Scheduler gas should not include an estimate for:

- persistent storage trie insertion/update performed later
- storage trie hashing
- account trie hashing caused by the storage root change
- trie database commit

### `CREATE`

`CREATE` and `CREATE2` are mixed operations. They include real execution work and write-like materialization work.

The child call execution should remain naturally accounted by the opcodes executed inside the created contract's initcode.

The create opcode's own scheduler write component should charge only for execution-phase materialization work:

- allocating/recording the created account
- setting nonce/balance/code/code-hash in the transaction state
- copying or retaining code bytes if that happens before commit
- computing the code hash if that is done during execution

It should not include later account trie insertion, storage trie updates, root hashing, or trie database commit.

For `CREATE2`, any address preimage/hash computation that actually happens during opcode execution should remain charged to execution scheduler gas. Only the later state-root portion should be excluded.

### `SELFDESTRUCT`

`SELFDESTRUCT` scheduler gas during execution should charge for:

- resolving the beneficiary
- recording the destruction marker
- recording any balance transfer effects
- immediate access-list or warm/cold bookkeeping

It should not include later account deletion from the trie, storage cleanup hashing, account trie hashing, or trie database commit.

## VM Implementation Shape

The main implementation should happen in the EVM. Top-level worker gas should stop being a direct alias for consensus gas at write opcodes.

Recommended shape:

1. Keep consensus gas accounting exactly where it is.
2. Have opcode execution record both ordinary gas consumed and the increment to `topLevelGasUsed`.
3. For most opcodes, increment `topLevelGasUsed` by the same amount as ordinary gas consumed.
4. For `SSTORE`, `CREATE`, `CREATE2`, and `SELFDESTRUCT`, increment `topLevelGasUsed` by the installed write scheduler cost instead.
5. Continue exposing the cumulative scheduler gas through `TopLevelGasConsumed()` so the deterministic executor's scheduling code does not need to know opcode details.

Conceptually:

```go
type operation struct {
    constantGas uint64
    dynamicGas  gasFunc

    schedulerAccountingGas uint64
}
```

Where:

- a zero or unset scheduler accounting value means "mirror ordinary gas for this opcode"
- write opcodes install a fork-aware scheduler accounting value
- the installed value is used only for `topLevelGasUsed`
- ordinary gas charging still uses `constantGas`, `dynamicGas`, gas-left checks, and refund logic exactly as before
- the scheduler accounting value must not price trie/root work that occurs later during block validation/commit

The opcode execution path should produce two accounting values:

- the ordinary gas consumed by the opcode, which continues through the existing EVM gas accounting path and affects gas remaining, refunds, receipt gas, and block gas admission
- the scheduler gas consumed by the opcode, which is passed to the existing top-level gas helper and only advances `topLevelGasUsed`

For the scheduler gas value passed to the top-level gas helper:

- for most opcodes, pass the ordinary gas consumed by the opcode
- for write opcodes, pass the installed scheduler accounting cost

This keeps the opcode classification close to the interpreter/jump-table logic. The existing top-level gas helper should remain a small accounting primitive: it receives the scheduler gas value selected by opcode execution and must never mutate gas remaining, refunds, receipt gas, or block gas admission.

The key requirement is that write opcodes can increment `topLevelGasUsed` by less than ordinary gas while receipts and gas-left behavior remain unchanged.

## Deterministic Commit Accounting

Commit scheduler gas should be zero for this step.

The reason is correctness, not pricing. `CommitTxn` publishes a transaction's write set incrementally through:

- `StateDBMVCCBlockState.ApplyWriteSet`
- `StateDBLastWriterBlockState.ApplyWriteSet`
- `AddLogs`
- `AddPreimages`

If those paths advance worker gas while only part of the write set is visible, another worker can start a later-gas transaction and select a snapshot/version that logically includes the committing transaction before all of its writes have been published. That can make the later transaction miss some writes from the committing transaction.

For now:

- commit storage writes do not charge scheduler gas
- commit lifecycle writes do not charge scheduler gas
- commit balance, nonce, code-hash, code, extra, and existence writes do not charge scheduler gas
- commit logs and preimages do not charge scheduler gas
- validation reads remain scheduler-visible

The current commit helper functions may remain in place as explicit no-ops. This keeps the call-site shape available for the future design without reintroducing the visibility race.

Reintroducing commit scheduler gas requires computing a commit-end version before publishing the write set and then publishing every write at that end version. That follow-up work is tracked in `doc/done/commit_end_version_write_gas_design.md`.

## Initial Pricing Policy

The first constants should be deliberately conservative and benchmark-driven.

Recommended starting rules:

| Phase | Operation | Scheduler charge |
| --- | --- | --- |
| Execution | `SSTORE` | fixed storage write-record cost |
| Execution | `CREATE` / `CREATE2` | fixed create-record cost |
| Execution | `SELFDESTRUCT` | fixed destruct-record cost |
| Validation | balance / nonce / code-hash / code read | scheduler `BALANCE` cost |
| Commit | any state write, lifecycle, log, or preimage | `0` until commit-end-version design |
| Validation / Commit | account existence / extra | `0` for now |
| Block validation/commit | root/hash/trie commit | not charged to deterministic worker gas |

Do not make `topLevelGasUsed` blindly follow full opcode gas for write operations. Full opcode gas intentionally includes economic considerations and costs that correspond to later state-root work, which are not aligned with deterministic execution time.

For `SELFDESTRUCT`, a fixed destruct-record cost is enough for this design because block execution only marks the account as deleted. Any expensive trie deletion or hashing work belongs to later block validation/commit accounting, not deterministic worker gas.

## Deterministic Executor Changes

The deterministic executor should keep its current sampling structure:

- sample worker gas before execution to form the transaction snapshot version
- publish execution completion position after execution
- sample again after validation before commit version assignment
- sample again after commit before publishing commit completion position

The change is what the samples observe:

- after execution, write-heavy transactions should have advanced by execution-phase write costs rather than full write opcode gas
- after commit, worker gas should not advance due to write-set publication
- successors should continue comparing against `execCompletionPos` and `commitCompletionPos` exactly as they do today

No deterministic ordering rule needs to change if `TopLevelGasConsumed()` remains the scheduler clock.

## Commit Version Semantics

Commit versions should continue to be chosen before `CommitTxn` applies the write set:

```text
commitVersion = commitVersionForWorkerGas(workerGasBeforeCommit, txIndex)
```

`CommitTxn` must not charge commit scheduler gas while applying the write set. After commit, the executor should re-sample worker gas and publish:

```text
commitCompletionPos = workerPositionForGas(workerGasAfterCommit, workerID)
```

This preserves the current meaning:

- the write version identifies the logical serialization point of the transaction
- the completion position identifies when the committing worker finished the commit work for successor scheduling
- because commit does not charge worker gas, `workerGasAfterCommit` should match `workerGasBeforeCommit` unless unrelated execution/validation accounting changed the worker clock outside commit

The commit completion position is still published only after the full write set, logs, and preimages are visible. That preserves the ordering barrier without allowing a partially published commit to advertise a later gas position.

## Interaction With Per-Worker Gas Admission

Per-worker gas admission must continue to use consensus transaction gas, not scheduler write gas.

Specifically:

- `ExecutionResult.GasUsed` remains the amount consumed from the per-worker block gas admission controller
- receipts continue to use consensus cumulative gas
- execution scheduler write charges must not reduce remaining block gas
- execution scheduler write charges must not make an otherwise valid transaction fail admission
- commit paths currently have no scheduler write charges

This preserves the separation introduced by the earlier design.

## Metrics And Calibration

Before choosing final constants, add or reuse metrics that split:

- transaction execution time
- deterministic validation time
- deterministic write-set commit time
- `StateDB.Finalise` or writeback materialization time
- state root hashing time
- trie database commit time

Then calibrate execution write scheduler constants against transaction execution and deterministic validation categories only. Deterministic write-set commit time should be measured so the future commit-end-version design has data, but it should not be folded into worker gas in this step. Root hashing and trie commit metrics should inform separate optimization work, not deterministic worker gas.

Useful benchmark blocks:

- many warm `SSTORE`s to existing slots
- many cold `SSTORE`s to new slots
- many small contract creates
- fewer large contract creates
- many `SELFDESTRUCT`s
- mixed read/write workloads where reads should still dominate scheduler gas if they dominate execution time

## Testing Plan

Add tests that verify:

- receipt gas for `SSTORE`, `CREATE`, and `SELFDESTRUCT` is unchanged
- per-worker gas admission still consumes `ExecutionResult.GasUsed`
- worker `topLevelGasUsed` for write-heavy transactions uses scheduler write costs, not full consensus gas
- non-write opcodes still increment `topLevelGasUsed` by ordinary gas consumed
- write opcodes still consume ordinary gas and produce unchanged gas-left/refund behavior
- deterministic `execCompletionPos` changes when execution write scheduler constants change
- deterministic `commitCompletionPos` does not advance due to commit write/log/preimage publication
- commit storage writes, lifecycle changes, metadata writes, logs, and preimages do not charge scheduler gas
- validation reads for balance, nonce, code-hash, and code use the scheduler accounting cost for `BALANCE` if that metadata-read policy is implemented

For regression coverage, include a test where two workers execute:

- one transaction with many `SSTORE`s
- one transaction with mostly CPU/read work

The write-heavy transaction should not be delayed in worker ordering as if later root hashing had already happened during block execution.

## Implementation Steps

1. Add or update VM scheduler accounting costs for `SSTORE`, `CREATE`, `CREATE2`, and `SELFDESTRUCT`.
2. Change EVM execution so ordinary gas accounting is untouched but write opcodes increment `topLevelGasUsed` by the scheduler accounting cost.
3. Keep deterministic commit charge helpers as no-ops so write-set publication does not advance worker gas.
4. If metadata validation-read accounting is implemented, make balance/nonce/code-hash/code validation reads resolve to scheduler `BALANCE`.
5. Keep deterministic executor sampling logic unchanged, but update tests to assert the new sampled positions.
6. Add benchmarks and tune constants from execution and validation time, excluding deterministic commit, root hashing, and trie commit time.

## Summary

The scheduler should charge write operations for the work they perform during block execution, not for Merkle-root work that happens later during block validation and commit.

That means:

- `SSTORE`, `CREATE`, and `SELFDESTRUCT` need revised scheduler accounting costs in the VM
- EVM ordinary gas accounting stays untouched while `topLevelGasUsed` changes for write opcodes
- deterministic commit should not charge write-set, log, or preimage scheduler gas until commit-end-version publication is designed
- validation reads may charge balance, nonce, code-hash, and code accesses using the scheduler `BALANCE` cost
- receipt gas and block gas admission stay unchanged
- later root hashing remains measured separately and is not folded into worker ordering
