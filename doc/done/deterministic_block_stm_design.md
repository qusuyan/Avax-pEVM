# Deterministic BlockSTM Executor Design

## Status

Done, revision 11. Implemented and verified: unit + `-race` suites for the
store, scheduler, and executor; schedule-determinism traces under
hook-forced adversarial interleavings; sequential-equivalence end-to-end
through the production `Process` path; reexecution presets and microbench
wiring (Implementation Steps 1–8 all landed). The remaining follow-ups live
in Open Questions. Extends `doc/done/block_stm_design.md` and
`doc/done/block_stm_delta_design.md` with the scheduling-determinism properties
of `doc/done/deterministic_parallel_evm_design.md`. New executor and block
state live in new files; existing executors, block states, and transaction
states are not modified.

Revision history:

- Rev 2: gas split out of the version identity (entry versions reuse
  `BlockSTMVersion`); pre-estimate clock bump; event-visibility example
  corrected.
- Rev 3: visibility materialized as stamps on per-tx slots plus versioned
  execution/validation cursors, replacing the free-floating event log.
- Rev 4 (author review + adversarial review round): balance folds walk in
  **decreasing** txIndex order with Set early-termination and explicit
  baseline fallback; `Record` regains `didNotWriteNewKeys` (point vs sweep
  validation rewinds); validation tasks bump the clock **at claim time** and
  run at cutoff `p+1`; claim preference follows the paper rule
  (validate only when the validation candidate is below the execution
  cursor); fast-forward's quiescence condition relaxed to per-worker
  (clock-passed or idle); the dependency protocol is redesigned (stamped
  `Blocked`/`ReadyW` states, per-tx publish-stamp log, entry-lock
  registration, `max` wake stamps); gas admission charges **only final
  executions** (aborted attempts refunded) and moves the admission check into
  the claim step; finalization surfaces `exec.Err`; determinism claims are
  scoped to the no-validation-charging configuration; plus the review round's
  spec-tightening fixes (atomic status triples, Recorded-TxnState
  immortality, destruct-validation divergence note, store-order completion).
- Rev 5 (author clarification): the two gas-exhaustion cases are
  distinguished — a tx exhausting its **own** gas limit is a valid `Failed`
  result, Recorded and receipted normally; consumption exceeding the
  **per-worker** budget stops the worker with an immediate deterministic
  hard error (invalid block). Rev 4's claim-side admission-skip machinery is
  removed. Abort refunds are widened from `exec.GasUsed` to the attempt's
  full clock contribution (so failed-application attempts' pre-charge is
  refunded too).
- Rev 6 (implementation review round 1): the **pre-claim barrier** closes
  the stamp-equality window — the gate admits equal-clock ties, so a
  validation claimed at p (cutoff p+1) could otherwise race a tied worker
  still publishing facts stamped exactly p; before any claim at position p,
  the worker now waits until every other worker has clock strictly above p
  or is idle, making the ≤p view complete and frozen. The same barrier
  deterministically serializes concurrent same-incarnation validations and
  guarantees cross-worker abort refunds have landed before any admission
  check. Dependency-dropped attempts' clock contributions are refunded
  (final-executions-only budgeting applies to them too). Worker-count and
  oversized-block guards added. The freeze-then-reconfirm rule (above)
  gained its arm-and-reconfirm implementation shape.
- Rev 7 (implementation review round 2): cross-worker abort refunds become
  **stamped ledger entries** — an abort at cutoff c appends (stamp=c, worker,
  amount), and each worker folds its OWN entries with stamp ≤ p into the
  admission at its next claim, after the barrier. This closes the one
  mutation the barrier could not cover (a validator claimed at the same
  position p carries clock p+1 and passes a barrier at p while its refund is
  still in flight); the admission counter is now single-writer per worker.
  The rev-5 `ErrGasLimitReached` backstop is actually implemented: a
  pool-starved attempt is released un-Recorded and raises the deterministic
  worker-budget error. The claim-side admission check gained pre-charge
  headroom (`tx.Gas() + TxGas ≤ remaining`) so admission and the
  execution-time gas pool cannot systematically disagree, and a
  budget-exhausted `RemainingGas` error maps to the indexed admission
  failure rather than an anonymous hard error. Refund channels carry
  observability counters asserted by regression tests. Round 3 closed two
  residues: the starvation classifier matches BOTH gas-pool sentinels
  (libevm's `core.ErrGasLimitReached` via `errors.Is` and coreth's
  module-distinct, textually identical sentinel by message — the executor
  package cannot import `graft/coreth/core` without a cycle), and the
  ledger→admission linkage is pinned by a refund-conservation equation
  (admission credits = abort + drop + fast-forward refunds − unfolded ledger
  residue) plus a `foldRefunds` unit test, both mutation-verified.
- Rev 8 (author review of the implementation): **two simplifications that
  supersede the rev-6 barrier and the rev-7 ledger.** (1) Validation
  cutoffs become STRICT at the claim position — the claim-time bump is
  removed, estimates stamp at the cutoff, and a single uniform end-of-task
  bump remains. With every cutoff strict, the least-gas gate alone provides
  availability: a fact stamped g is published while its producer's clock is
  exactly g, and any claim at p > g requires that producer to have bumped
  past p, i.e. after the publication completed; facts stamped exactly p are
  invisible at p. The pre-claim barrier is deleted (`othersPastOrIdle`
  survives only in the fast-forward/done quiescence logic). Concurrent
  same-incarnation validations can now only be claimed at the SAME position
  (an in-flight validator's clock pins the gate below any higher claim), so
  the abort stamp is position-determined and the tryAbort winner is
  unobservable. (2) Per-worker budgets become MONOTONE
  (deterministic-executor parity): abort and dependency-drop refunds and the
  refund ledger are deleted; only the self-issued stipend refund (the
  commitTx contract) and the budget-neutral fast-forward refund remain,
  both own-worker and claim-ordered, so `remaining(w)` reads only own-worker
  state and is trivially schedule-pure. Aborted attempts' burn stays
  charged, absorbed by the per-worker BlockGasLimit headroom exactly as in
  the `deterministic` executor. The tx SENDER is only ever charged the
  final execution's gas via the receipts (unchanged).
- Rev 9 (final alignment pass, doc marked done): doc aligned with the
  landed implementation — `claimMu` documented as a TryLock-with-panic
  gate-integrity assertion; scheduler slot bit widths (status 4 |
  incarnation 16 | stamp 44, panic on overflow) recorded; the
  check-then-store (not CAS) slot-transition discipline and the actual
  worker shutdown defer (panic recovery + idle-then-done store order, no
  BlockSTM `inFlight` counter) corrected in the step list; Step 8 updated
  from a plan to the landed e2e/reexecution/microbench wiring.
- Rev 10 (scheduler cost review, author-driven, after profiling against
  `block-stm` on production traces): three claim-path costs eliminated.
  (1) Rewind logs became a lock-free MPSC push (one CAS per publisher)
  handed off to a claimer-private stamp-ordered min-heap: absorption pops
  the `< p` prefix exactly once — claims are non-decreasing, so a
  materialized operation never needs undoing — and the pending minimum is
  an O(1) peek. (2) The validation cursor became a resumable frontier: it
  advances permanently past ineligible indexes and past each consumed
  candidate, its pending set tracks only points below it (batch-cleared
  when overtaken), and the scan is bounded by the fresh-execution frontier
  — an index never issued cannot be Executed — making the no-candidate
  proof and sweep re-scans proportional to the in-flight window rather
  than the block size. (3) The drained predicate's O(n) slot scan became
  the live `executedCount` (+1 publish, −1 abort). Per-round costs are now
  flat in block size and rewind backlog (~80–120ns; formerly up to
  ~12.5µs), worth +16–18% end-to-end on wide multi-thousand-tx blocks at
  16 workers; the remaining high-worker-count gap to `block-stm` is gate
  hand-off wait, not claim logic. The validation-charging experiment is
  summarized under open question 2.
- Rev 11 (paper alignment): fast-forward jumps are no longer refunded.
  Under a per-worker gas limit, idle gas time counts toward a worker's
  limit, as the `deterministic-prebuilt` executor already charges its
  advance to a task's scheduled start, so the only budget credit left is
  the self-issued stipend refund. Clocks, and hence schedules, are
  unchanged; only `remaining(w)` shrinks by the jumps.

## Goal

A new executor, `deterministic-block-stm`, that keeps BlockSTM's optimistic
publish-at-execution model (speculative writes, incarnations, estimate
dependencies, validation-driven re-execution) but makes the **entire schedule**
deterministic: given the same block, worker count, and configuration, repeated
runs produce the same task assignment, the same versions, the same incarnation
counts, and the same final state — not merely the same outputs.

Three changes relative to the existing `block-stm` executor:

1. **Schedule.** A worker may claim its next task (execute *or* validate) only
   when it is the least-gas worker among non-exited workers, ties broken by
   lower worker ID. This replaces BlockSTM's free-running task claiming.
2. **Gas.** Per-worker gas admission (`perWorkerGasAdmission`), as in the
   `deterministic` executor, replaces the shared block-wide pool. Budgets are
   **monotone** (deterministic-executor parity): all burn — including aborted
   and dependency-dropped attempts — stays charged, absorbed by the
   per-worker BlockGasLimit headroom; only the self-issued stipend refund
   credits the budget (see Gas Admission).
3. **Version key.** Reads become gas-cutoff *and* txIndex filtered, and **all
   incarnations are kept forever**: no in-place retraction (`removeAt`), no
   in-place estimate conversion (`markEstimateAt`), no entry replacement
   (`upsert`-overwrite). The store becomes append-only.

## Non-Goals

- Modifying `BlockSTMExecutor`, `DeterministicExecutor`,
  `StateDBBlockSTMBlockState`, `StateDBMVCCBlockState`, `BaseTxnState`,
  `DeltaTxnState`, or `executorCore`. All are reused as-is or left alone.
- Cross-machine determinism with defaulted worker counts. The worker count
  will be provided as configuration at full-integration time; for research
  and measurement runs the existing GOMAXPROCS default is acceptable on a
  fixed machine.
- Block building / transaction repacking.
- Prebuilt-schedule emission. Note (author review): schedules recorded from
  this executor are **not** valid inputs to the existing
  `PrebuiltScheduleExecutor`, which assumes sequential-validation visibility
  (write sets visible only after validation/commit); this executor makes
  write sets visible at execution end. A separate BlockSTM-visibility
  prebuilt executor will be needed — a small variant, since validation tasks
  consume only 1–2 gas when no re-execution occurs. Out of scope here.
- Validation-read charging. The new block state charges nothing during
  validation; only the gas of executions (and the explicit ±1 bumps) drives
  the clock. Charging validation reads deterministically is future work (it
  requires end-of-task stamping — see Open Questions).

## Version Model

### Gas is a filter dimension, not part of the version identity

Visibility filters on two independent dimensions — `entry.gas < startGas` AND
`entry.txIndex < readerTx` — so folding gas into a single ordered version
number is a trap: the packed order would disagree with visibility (a low-gas
entry from a *higher* tx must stay invisible to a high-gas reader from a
*lower* tx). Rather than carrying a three-field packed version and forbidding
packed comparisons, gas is split out entirely:

- **Entry identity** (what `VersionedValue.Version` carries, what read sets
  record, what validation compares) reuses the existing BlockSTM encoding
  unchanged:

  ```go
  BlockSTMVersion(txIndex, incarnation) = (txIndex+1)<<32 | incarnation
  ```

  This is sufficient as an identity: an incarnation publishes a concrete
  value for a key at most once, and reads never return estimates as values
  (they error), so `(txIndex, incarnation)` uniquely names any readable
  entry. `COMMITTED_VERSION == 0` stays unambiguous, incarnations keep the
  full 32 bits, and the existing helpers
  (`BlockSTMVersion`, `blockSTMTxIndexFromVersion`,
  `blockSTMIncarnationFromVersion`) are reused verbatim.

- **Gas** is a plain `uint64` field on each stored entry, used only for the
  cutoff comparison.

- **The snapshot** is the only place gas and the reader's identity travel
  together, because `BlockState.Read/Exists/ValidateReadSet` accept a single
  scalar and `BaseTxnState` (unmodifiable) forwards it opaquely. It packs
  like the deterministic executor's versions — 48 bits of gas, 16 bits of
  txIndex:

  ```go
  DetBlockSTMSnapshotVersion(gas, readerTx) = gas<<16 | uint64(readerTx+1)
  ```

  Snapshots are never stored, never compared to entry versions, and never
  appear in read sets; the store decodes them into `(startGas, readerTx)` on
  arrival. `txIndex+1` keeps zero unambiguous and caps blocks at 65 535
  transactions, within the stated 2^16 bound.

### Which versions and stamps are produced where

| Event                 | Entry version (identity)        | Gas stamp                                    |
|-----------------------|---------------------------------|----------------------------------------------|
| Execution snapshot    | — (cutoff only)                 | claim gas `p`                                |
| Execution publish     | `BlockSTMVersion(t, inc)`       | exec end gas                                 |
| Retraction mark       | `BlockSTMVersion(t, inc)`       | exec end gas (same publish)                  |
| Validation snapshot   | — (cutoff only)                 | claim gas `p` (strict, like executions)      |
| Estimate mark         | `BlockSTMVersion(t, abortedInc)`| `p` (= the validation cutoff)                |
| Baseline read         | `COMMITTED_VERSION`             | —                                            |

With no re-execution, publish stamps degenerate to a per-worker gas clock
with per-tx tags — the `deterministic` executor's shape, as intended.

## Block State: `StateDBDeterministicBlockSTMBlockState`

New file: `graft/coreth/core/parallel/statedb_deterministic_block_stm_block_state.go`
(package `parallel`, so it can reuse the unexported `TxWriteSet` /
`TxReadSet` internals, `mergeBalanceWrites`, `resolveBalanceWrite`,
`stateReaderCache`, `txLogs`/`txPreimages`, and lifecycle enums).

### Entry model

```go
type detEntryKind uint8

const (
    detEntryConcrete detEntryKind = iota // a real published value
    detEntryEstimate                     // aborted incarnation's key, value unknown
    detEntryRetract                      // this incarnation no longer writes the key
)

type detValueEntry struct {
    gas         uint64           // filter dimension (not part of identity)
    incarnation uint32
    kind        detEntryKind
    value       StateObjectValue // valid only for detEntryConcrete
}

// Per (key, txIndex): entries in strictly increasing gas order (asserted on
// append; guaranteed by the bump rules + claim filtering, see Scheduler).
type detTxColumn struct {
    txIndex int
    entries []detValueEntry
}

// Per key: columns sorted by txIndex; a publishing tx does a sorted insert of
// its column on first touch (publications arrive in arbitrary txIndex order),
// then appends to its own column thereafter.
type detValueHistory struct {
    mu      sync.RWMutex
    columns []detTxColumn
}
```

`detExistenceHistory` mirrors this with `exists bool` payloads. The
per-account aggregate mirrors `blockSTMAccountState`: existence, balance,
nonce, codeHash, code, extra, plus a `sync.Map` of storage slots.

Append-only is a hard invariant: no `removeAt`, no `markEstimateAt`, no
`upsert` replacement. History is immutable once written, which is what makes
"read at a gas between two incarnations" well-defined forever.

### Read rule

For reader `t` at cutoff gas `g` (both decoded from the snapshot):

1. **Per-tx contribution.** For each column with `txIndex < t`, the
   contribution is the entry with the highest gas `< g` (none if all entries
   have gas ≥ `g`). Because per-column entries are gas-monotone and each
   incarnation's entries strictly supersede the previous one's (estimate
   above the publish it invalidates; next incarnation's publish above that),
   the highest-gas visible entry is also the highest visible incarnation.
   This is what yields *A-then-B*: with `A` published at `g1` and `B` at
   `g2 > g1`, a cutoff in `(g1, g2]` resolves `A`.
2. **Non-balance keys.** Walk columns from the highest `txIndex < t`
   downward. Skip columns with no visible contribution and columns whose
   visible contribution is a `Retract` (the latest visible incarnation of
   that tx does not touch the key — fall through to earlier txs). The first
   remaining contribution wins: `Estimate` → return
   `&ErrEstimateDependency{BlockingTx: column.txIndex}`; `Concrete` → return
   the value tagged `BlockSTMVersion(column.txIndex, entry.incarnation)`. No
   column contributes → fall through to the `stateReaderCache` baseline at
   `COMMITTED_VERSION`.
3. **Balance.** Walk columns in **decreasing** txIndex order (author review:
   deltas are Add/Sub and merge commutatively, so the fold can run backward
   and stop at the first `Set` instead of replaying history from the
   beginning). Maintain a delta accumulator (initially empty) and record the
   first concrete contribution encountered as the *latest contributing
   version*:
   - Visible contribution is `Retract` or absent → skip the column.
   - `Estimate` → return `&ErrEstimateDependency{BlockingTx: column.txIndex}`.
     This is automatically the "uncleared estimate" case: a clearing `Set`
     from a higher tx would have terminated the walk before reaching it, and
     deltas above an estimate never clear it — equivalent to the
     increasing-order clearing rule of `aggregateBalanceBefore`, by
     construction.
   - `Set(v)` → **stop**: result = `v` combined with the accumulated deltas
     (`resolveBalanceWrite` per delta; they commute).
   - `Delta(d)` → merge into the accumulator (`mergeBalanceWrites` on the
     delta pair; an exact cancel keeps a zero delta and the walk continues —
     the Set(0)-shortcut trap cannot arise because a zero accumulator still
     resolves against whatever terminates the walk).
   - Walk exhausted with no `Set` → resolve the accumulator against the
     **baseline** balance. If there was no concrete contribution at all
     (columns empty, all-retracted, or no columns), this degenerates to the
     plain baseline read at `COMMITTED_VERSION` — retracts never count as
     contributions (review finding: the `hasAny` trap of a verbatim
     `aggregateBalanceBefore` transplant is thereby structurally excluded).

   The result is always returned as a fully-resolved `NewBalanceSetValue`
   with the latest contributing version, so `BaseTxnState`/`DeltaTxnState`
   need no changes.
4. **Existence / EIP-6780.** `Exists` resolves through the existence
   histories with the same visibility rule. `Read` for non-balance keys first
   resolves existence: if the winning visible lifecycle contribution is a
   destruct (`exists == false`), non-balance fields read empty **tagged with
   the lifecycle entry's version** (mirroring the destruct-visibility block
   in the existing BlockSTM `Read`).

### Publication (`Record`)

Called by the executor after a successful execution attempt of
`(txIndex, incarnation)` ending at worker clock `endGas`:

```go
func (b *...) Record(txIndex int, incarnation uint32, endGas uint64,
    readSet *TxReadSet, writeSet *TxWriteSet) (didNotWriteNewKeys bool)
```

1. Compute the written key set (reuse the `collectWrittenKeys` shape,
   including lifecycle accounts).
2. **Retraction marks instead of retraction.** Diff against
   `writtenKeys[txIndex]` (tracked per latest incarnation): for every key
   the previous incarnation wrote that this one does not, append a
   `detEntryRetract` at gas `endGas`, incarnation `incarnation`. This
   replaces `retractStalePrevWrites`, which physically deleted entries.
3. Append `detEntryConcrete` entries for every key in the write set at gas
   `endGas`; lifecycle writes append existence entries exactly following
   `applyWriteSetSpeculative`'s mapping.
4. Append `(endGas, incarnation, readSet)` to the per-tx **stamped read-set
   list** (see Validation for why this is a stamped list, not a last-wins
   pointer).
5. Store `writtenKeys[txIndex] = newKeys` and return `didNotWriteNewKeys` —
   true iff the new key set is a subset of the previous incarnation's
   (first publication: true iff the write set is empty). Restored in rev 4
   (author review): the scheduler uses it to scope the publication's
   validation rewind to a **point** rewind (only this tx needs validation)
   versus a **sweep** rewind (successors must revalidate too) — see the
   cursor section.

Logs and preimages are staged before `Record` (same ordering rule as the
BlockSTM executor: a visible `Record` implies staged side effects). Per-tx
logs/preimages remain last-publication-wins atomics; only finalization reads
them, after all publication has quiesced.

**Lifetime invariant (review finding).** Any `TxnState` whose read set has
been passed to `Record` is immortal for the run: it is never `Reset` and
never returned to the `executorCore` pool, because the stamped read-set list
holds its `*TxReadSet` for the rest of the block and `BuildReceipt` needs the
final incarnation's state at finalization. Only dependency-dropped and
pool-starved attempts — neither of which reaches `Record` — go through
`releaseExecutionData`. Superseded incarnations become GC garbage — the same
trade the existing BlockSTM executor documents at its `finalData` swap.

### Why retraction marks are required (discovered issue)

Keeping all incarnations and merely *adding* estimate marks is not sufficient
on its own. Consider: incarnation 0 of tx `t` writes key `K`; validation
fails; estimate marks are appended for `K`; incarnation 1 does **not** write
`K`. Without retraction, `K`'s column for `t` ends in an estimate forever: any
later reader resolves `t`'s contribution to `Estimate`, blocks on `t`,
re-executes when `t` publishes — and blocks again, forever. A livelock.

The fix is the append-only tombstone above: incarnation 1's publish appends
`Retract` entries (at its publish gas) for the keys it dropped. Readers above
that gas skip `t`'s column for `K` and fall through to earlier transactions;
readers *below* it still deterministically replay history (concrete below the
estimate's gas, estimate between). This preserves "never mutate history"
while restoring BlockSTM's stale-key semantics.

### Estimates (`AppendEstimates`)

On validation failure of `(txIndex, incarnation)` claimed at position `p`
(the validation's strict cutoff — rev 8), append `detEntryEstimate` entries
at gas `p`, incarnation `incarnation` (the aborted one), for every key in
`writtenKeys[txIndex]`, including its lifecycle accounts' existence
histories. Keys already ending in `Retract` keep their tombstone (they are
not re-estimated).

Uniqueness and ordering need no extra bump (rev 8): claim eligibility puts
the validated publication strictly below `p` (its publish rewind had to be
visible at the claim), so the estimate at `p` strictly supersedes it; the
re-execution is claimable only at positions above `p` (its ready rewind is
stamped `p`) and publishes at its end gas above that. Column ordering is
always `concrete(inc i) < estimate(inc i) < concrete/retract(inc i+1) < …`,
strictly increasing in gas. Competing validations of the same incarnation
can only be claimed at the SAME position — an in-flight validator's clock
pins the gate below any higher claim — so they would stamp identically, only
one appends (the `tryAbort` incarnation check), and the winner is
unobservable.

### Validation (`ValidateReadSetAt`)

```go
func (b *...) ValidateReadSetAt(txIndex int, cutoffGas uint64, workerID int) bool
```

Select the read set from the stamped list: the entry with the highest
`gas < cutoffGas`. (A last-wins pointer would be a wall-clock race; the
stamped list makes the choice a pure function of the cutoff.)

Then, for every recorded read, re-resolve at `(cutoffGas, txIndex)` **under
the full read rule above — including step 4's existence/destruct gating** —
and compare:

- Non-balance and existence: version-identity equality
  (`BlockSTMVersion(tx, inc)` vs recorded). An `Estimate` resolution fails
  validation (cannot validate yet).
- Balance: **both** the latest contributing version and the re-folded
  resolved value, preserving the delta-commutation fix from
  `doc/done/block_stm_delta_design.md`. The insert-below-latest hazard is
  unchanged here (a predecessor's later-published delta lands below the
  recorded contributor in txIndex order), so the value comparison remains
  load-bearing.

**Intentional divergence from the existing store (review finding).** The
existing `currentValueVersion` resolves only the per-field history with no
existence gating; transplanting it literally would make a cross-tx
destruct-gated read (recorded at the lifecycle entry's version) permanently
mismatch the field writer's version — in this executor a deterministic
abort/re-execute livelock. Re-resolving through the full read rule (as
mandated above) is the correct behavior and is deliberately *not* equivalent
to the existing validator. A cross-tx test is required: predecessor writes a
field, a later predecessor destructs the account without writing that field,
a successor reads the field — the successor's validation must pass while the
destruct stands. (Side note for the existing code, out of scope here: the
same corner appears latent in the current BlockSTM store for pre-Cancun
cross-tx SELFDESTRUCT; `eip6780_create_destruct_test.go` covers only the
same-tx case where the two versions coincide.)

The interface method `ValidateReadSet(rs, snapshotVersion, workerID)` decodes
`(cutoffGas, txIndex)` from the snapshot and delegates. `ApplyWriteSet`
panics (publication goes through `Record`). The validating worker's real
`workerID` is passed to the baseline cache (fixing the hardcoded `0` in the
current `runValidateTask`).

### Finalization (`WriteBack` / `Commit`)

Runs after the scheduler has terminated (quiescent, single-threaded):

1. Assert no **dangling** estimates: for every column, the *final* entry must
   not be `detEntryEstimate`.
2. Per key, the end-of-block view is the read rule evaluated at cutoff
   `(gas=∞, txIndex=txCount)`: highest-tx non-retract column contribution for
   non-balance keys; the decreasing-order balance fold for balance.
   Lifecycle gating (`shouldApplyField`, destruct suppression, create-epoch
   minimum) carries over structurally from the existing BlockSTM `WriteBack`.
3. `preloadWrittenAccounts`, log/preimage replay in tx order with
   `SetTxContext`, `FinaliseHelper`, and `Commit` are copied structurally
   unchanged.

## Scheduler

New files: `graft/coreth/core/parallel/blockexecutor/deterministic_block_stm_scheduler.go`
and `.../deterministic_block_stm_executor.go`.

### The claim gate

A worker may claim its next task only when it is the least-gas worker:

```go
// identical shape to DeterministicExecutor.isLeastGasWorker
leastGas(w) := ∀ other non-done worker o:
    gas(o) > gas(w) || (gas(o) == gas(w) && o.id > w.id)
```

with `gas(w) = executorCore.workerGasConsumed(w)` (live, monotone). Exited
workers (`workerDone`) are excluded. Both execute *and* validate claims pass
through this gate — there are no continuation fast paths.

**Claims are serialized** (same monotonicity argument as `deterministic`): at
any instant at most one worker satisfies the gate, and its clock strictly
advances per task — via the execution pre-charge, the uniform end-of-task
bump, or a fast-forward — so successive claims occur at non-decreasing
`(gas, workerID)` positions, and claim-side state (cursor bases,
applied-rewind bookkeeping, point-validation and ready sets) is effectively
single-threaded.

Two clock behaviors matter repeatedly below. An execution claim releases the
gate almost immediately: `executeTx` pre-charges TxGas up front, lifting the
worker above waiting contenders while the EVM still runs. A validation is
clock-static for its whole body (rev 8: no
claim-time bump) and therefore **pins the gate below any higher position**
for its wall duration: no claim above its position can happen until it ends
and bumps. Claims AT its position by lower-ID tie partners can proceed —
with strict cutoffs they cannot observe anything the in-flight validation
publishes (stamped exactly at that position), so the tie is harmless.

**Availability without a barrier (rev 8).** Every cutoff in the system is
strict at the claim position: execution snapshots, validation cutoffs,
rewind absorption, and read-set selection all consume stamps `< p`. A fact
stamped `g` is published while its producer's clock is exactly `g`
(executions publish at their already-reached end gas; validations publish at
their static claim position); the producer's clock passes `g` only at its
end-of-task bump, after the publication completes. A claim at `p > g`
requires (gate) the producer's clock to be `≥ p > g` — so the publication
wall-completed before the claim. A producer parked at exactly `p` may be
mid-publication, but its facts are stamped `p` and therefore invisible to
any strict cutoff at `p`; they are consumed by later claims, above `p`,
which the producer's pinned clock blocks until it finishes. This is the
whole availability argument — the rev-6 pre-claim barrier existed only to
cover validation cutoffs of `p+1`, which rev 8 removed.

### Event visibility: the core rule

Scheduler-relevant facts are produced at task *end* (publications, aborts,
dependency wakes) and stamped with the producing worker's clock at that
moment. Production order does not match stamp order wall-clock-wise — the
inversion enters through the pre-charge window:

> Worker A claims an exec at gas 100; the pre-charge lifts A to 121 000 and
> the exec runs on (it will end, and publish, at stamp 130 000). Worker B,
> clock 105 000, is now least and claims a validation at 105 000; it runs
> long and publishes its estimates at stamp 105 001 — wall-clock *after* A's
> publish at stamp 130 000 has already landed.

So events arrive out of stamp order, and any rule that consumes them "as
they arrive" is wall-clock dependent. The rule that restores determinism:

> **A claimer at gas `p` consumes exactly the state stamped `< p` and must
> ignore state stamped `≥ p`.**

A claim is an MVCC read of scheduler state at cutoff `p` — the same rule the
data store applies to reads, applied to the scheduler.

- *Necessity.* While A's exec is in flight, worker C at clock 110 000 can
  claim. Whether A's publish-at-130 000 has wall-landed by C's claim is OS
  timing; if C consumed it, run-to-run schedules would fork. Under the
  filter C ignores it either way, deterministically.
- *Availability.* When C claims at `p`, every other worker's clock is ≥ `p`
  (the gate). State stamped `g < p` was produced when its worker's clock
  *was* `g`; that clock has since passed `p`, so production wall-happened
  before the claim — provided each task stores in the mandated order:

  > MVCC entries → stamped status triple → cursor rewinds / point entries →
  > end-of-task clock advance → idle flag (strictly last).

  The final element is a review-round fix: the fast-forward and done checks
  read state at stamps ≥ `p` and are protected only by the idle/quiescence
  observation, which is sound only if a task's retirement is the last thing
  it publishes. Go's seq-cst atomics supply the memory ordering; the store
  order is on the implementation.

Mid-task store reads inherit the same guarantee: an entry with gas below the
task's cutoff was wall-published before the claim, so a task never misses
data it is entitled to see.

### Scheduler state: stamped transaction slots + versioned cursors

Every piece of state a claim consults is either **claim-side** (mutated only
in claim order, serialized, no stamps needed) or **task-side** (published at
task end as a single atomic unit, stamped, interpreted through the claimer's
cutoff):

```go
type detTxStatus uint8

const (
    statusReady    detTxStatus = iota // fresh, never executed
    statusExecuting                    // claimed (claim-side transition)
    statusExecuted                     // published; validatable
    statusReadyA                       // aborted by validation; re-executable
    statusBlocked                      // attempt hit an estimate; waiting
    statusReadyW                       // woken from Blocked; re-executable
)

type detTxEntry struct {
    mu         sync.Mutex
    slot       atomic.Uint64  // packed status(4) | incarnation(16) | stamp(44) —
                              // ONE atomic word so (status, stamp, incarnation)
                              // publish together; no torn windows (review fix).
                              // Packing panics on overflow: live incarnation
                              // counts are bounded at 2^16−1 and slot stamps at
                              // 2^44 (entry-version identity keeps the full
                              // 32-bit BlockSTMVersion incarnation; only this
                              // live-slot encoding is narrower)
    publishLog []uint64       // append-only stamps of this tx's Record calls
                              //   (guarded by mu; see Dependencies)
    dependents map[int]uint64 // dependent tx -> registeredAtGas (guarded by mu)
}

type detCursorRewind struct { stamp uint64; idx int; point bool }

// Rewind buffer (rev 10): a lock-free MPSC change log plus a claimer-private
// min-heap. Producers (publish, wake, abort paths — concurrent) push with a
// single CAS onto the append-only log; the claimer — serialized by the gate
// — swaps the whole log out at claim time and routes each entry by
// visibility: entries stamped < p are materialized directly (they never pay
// heap maintenance), and only invisible (≥ p) entries are buffered in the
// heap, whose visible prefix is popped first. Each entry is materialized
// EXACTLY ONCE — claim positions are non-decreasing, so a materialized
// operation never needs undoing — and the buffer's minimum stamp is an O(1)
// peek. No mutex anywhere on the publish or claim path.
type detRewindLog struct {
    head atomic.Pointer[detRewindNode] // CAS push side (producers)
    heap []detCursorRewind             // claimer-private; invisible entries only
}

// Cursor pairs (rev 10): a resumable scan frontier plus a pending set of
// point rewinds strictly below it. The frontier advances permanently — past
// ineligible indexes and past a consumed candidate (+1) — so a claim never
// re-scans a finished segment; a sweep rewind lowers it to re-cover the
// segment above the rewound index. Pending entries at or above the frontier
// are dropped (batch-cleared at peek): the frontier covers those indexes
// when it reaches them. The validation scan is additionally BOUNDED BY the
// fresh-execution frontier: an index never issued cannot be Executed (and
// the paper rule rejects it as a candidate anyway), so both the
// "no candidate" proof and a sweep's re-scan cost are proportional to the
// in-flight window (Executing/Blocked/aborted holes below execBase), not
// the block size.
execBase int;   execPending detIntSet // re-execution/wake points < execBase
valBase  int;   valPending  detIntSet // re-validation points < valBase

executedCount atomic.Int64 // live Executed slots: +1 on publish, −1 on
                           // abort — the O(1) form of "every slot Executed"
                           // in the derived done predicate
workerIdle []atomic.Bool   // stored strictly last per task (store order)
workerDone []atomic.Bool
```

**Effective status as-of-`p`.** A claimer at `p` interprets the packed slot:
if `stamp < p` (or the entry is in its initial `Ready` state) the recorded
status is current; if `stamp ≥ p` the transition is invisible and the
effective status is its *source* state:

| Recorded (invisible)     | Effective as-of-`p`                  | Claimable? |
|--------------------------|--------------------------------------|------------|
| `Executed` @ inc k       | still `Executing`                    | no         |
| `ReadyA` @ inc k>0       | still `Executed` @ inc k−1           | validatable|
| `Blocked`                | still `Executing`                    | no         |
| `ReadyW` @ inc k>0       | still `Blocked` (or `Executing`)     | no         |

The distinct `ReadyA`/`ReadyW` values are the review round's discriminator
fix: an invisible post-abort Ready must reconstruct to "validatable at the
previous incarnation" while an invisible post-wake Ready must reconstruct to
"ineligible" — a single undifferentiated Ready cannot encode both. Claim-side
both are simply claimable-for-execution once visible.

The one-slot-suffices argument, amended: claims are non-decreasing in gas,
and a tx's next lifecycle task is only claimable once the enabling
transition's stamp (carried by its rewind) is visible to the claiming
position, so at most one *eligibility-relevant* transition per tx is ever
invisible. The `Blocked → ReadyW` pair can both be invisible to a low
claimer, but both reconstruct to "ineligible", so the ambiguity is
harmless.

**Effective cursor as-of-`p`.** Rewinds materialize at claim time, exactly
once: entries stamped `< p` are popped from the buffer — a sweep lowers the
frontier to `min(base, idx)`, a point feeds the pending set iff below the
base — and entries stamped `≥ p` stay buffered and invisible. Equal-stamp
rewinds commute (min / set-insert / drop-for-frontier-coverage), so no
tie-break is needed. Every task-side transition is published together with
the rewind that makes it reachable:

- exec publish of `t` at `endGas`, `didNotWriteNewKeys == true` →
  **point** `valRewinds.push(endGas, t)` — only `t` needs
  (re)validation; successors that depended were already swept at abort time
  (author review: this restores the BlockSTM `didNotWriteNewKeys`
  optimization);
- exec publish of `t` at `endGas`, new keys written →
  **sweep** `valRewinds.push(endGas, t)` — successors may hold stale
  reads of the newly-written keys;
- validation failure of `t` at its cutoff `p` →
  **sweep** `valRewinds.push(p, t+1)` (successors revalidate past
  the estimates) and **point** `execRewinds.push(p, t)` (the
  re-execution);
- dependency wake of `d` → **point** `execRewinds.push(wakeStamp, d)`
  (see Dependencies).

These rewinds resolve the two claim races identified in review by
construction: whether the next claimer validates `t` or executes fresh work
depends only on whether `t`'s publish stamp is `< p` (not on wall
completion), and whether it claims a re-execution or the next fresh tx
depends only on whether the abort's rewind stamp is `< p`.

### Claim algorithm

```go
func (s *scheduler) nextTask(w workerID) (task, bool):
    for:
        if stop || ctx.Err(): return none
        p := core.workerGasConsumed(w)
        if !leastGas(w, p): gosched; continue
        // No barrier (rev 8): every cutoff is strict at p, so the gate alone
        // guarantees all consumed (<p) facts have wall-landed.
        apply rewinds with stamp < p          // popped exactly once: sweep lowers the
                                              // frontier; point feeds pending iff below it
        // validation candidate: lowest pending point (< valBase), else the frontier
        // scan — bounded by execBase, skips ineligible indexes permanently, resumes
        // where the previous claim stopped
        v, hasV := lowestValidationCandidate(p)
        // paper rule (author review): validating an index that has not even been
        // issued for execution is pointless — prefer validation only below the
        // execution frontier.
        if hasV && v < execBase:
            if entry[v].effectiveStatusAt(p) == Executed:
                consume candidate             // pending: remove; frontier: valBase = v+1
                return validate(v) @ cutoff p // strict, like execution snapshots (rev 8)
            consume candidate                 // not visibly executed; its own
                                              // publish rewind re-enqueues it later
            continue
        // execution: pending ready set (ReadyA/ReadyW, lowest first), else fresh cursor
        if t, ok := nextExecutionCandidate(p); ok:   // ready set ascending, then fresh cursor
            if remaining(w) < gasLimit(t) + TxGas:  // rev-7 pre-charge headroom
                storeErr(TxIndexedError{t, "gas limit reached"})   // invalid block
                return none                   // deterministic — remaining(w) is a
                                              // pure function of the schedule
            store slot -> Executing (claim-side, under claimMu; status asserted)
            return execute(t) @ snapshot p
        // nothing eligible as-of-p
        gPending, hasPending := minPendingStamp(>= p)   // rewinds & point entries
        if hasPending:
            if ∀ other non-done worker X: clock(X) > gPending || workerIdle[X]:
                fastForward(w, gPending + 1 - p); continue   // charged
            gosched; continue
        if allQuiescent():                    // every worker idle, no pending anything
            setDone; return none              // done predicate is DERIVED: quiescent
                                              // + cursors exhausted + no pending
                                              // rewinds + executedCount == txCount
                                              // (the O(1) form of "every slot Executed")
        gosched
```

Status transitions are mutex-guarded check-then-store writes whose status
asserts serve as mutual-exclusion safety nets (there is no CAS retry loop);
every eligibility decision goes through the effective-as-of-`p`
interpretation. The quiescence branch is the **one deliberately unfiltered
reader** (it inspects stamps ≥ `p` and live idle flags); its determinism
rests on the store order's "idle flag strictly last" rule plus the fact that
idle workers cannot start work while the claimer is least.

`claimMu` — the claim-side serializer named in the pseudocode — is acquired
with a **non-blocking TryLock that panics on contention**. The least-gas
gate already guarantees at most one worker is inside a claim at any time, so
the lock can never legitimately be contended: a failed TryLock means the
gate or clock ordering is broken, and failing loudly beats silently
serializing, which would mask the bug as an unexplained schedule fork. A
successful TryLock/Unlock pair still provides the acquire/release edge that
orders the plain (non-atomic) claim-side fields between consecutive
claimers, independent of the worker-clock atomics.

### Fast-forward: reaching work stamped above an idle worker's clock

Near end-of-block, the least worker W (clock 50 000) may find nothing
eligible while pending work exists at stamps above it (e.g. an abort's
re-execution rewind at 81 000 produced by another worker). W cannot claim it
at cutoff 50 000 — it would run blind to the very publication that enabled
it — and no other worker may claim while W is least. The claim of such work
*is* a clock jump plus a claim.

Rev 4 relaxes the jump condition (author review): quiescence of the whole
pool (`numActiveTasks == 0`) is stronger than needed. It suffices that **no
worker can ever publish anything below the jump target**:

> Let `gPending` = the minimum visible pending stamp ≥ `p`. W may jump to
> `gPending + 1` once every other non-done worker either has clock
> `> gPending` (its future publications are stamped at its end gas ≥ its
> live clock, hence above the target) or is **idle** (it publishes nothing,
> and cannot start anything while W is least).

Idle workers parked at low clocks are the reason the condition needs the
idle disjunct (author review addendum): they can never advance themselves —
waiting for their clocks to pass `gPending` would livelock. Ignoring them is
safe precisely because the gate freezes them while W decides, and the
idle flag is stored after all of a task's publications (store order), so an
observed-idle worker's rewinds are already visible. Determinism: a busy
worker below the candidate either surpasses it (never lowering the pending
minimum — its end stamp exceeds its live clock) or retires first and lands
its rewinds (deterministically lowering `gPending`); either way the jump
target the condition first admits is a pure function of the schedule, and W
is least throughout, so no claims interleave. The jump is
`core.AddTopLevelGas` and stays charged to the worker's budget (Rev 11;
it was refunded through `gasAdmission.RefundGas` before). After W jumps and claims, the next idle worker (now
least) advances the same way, so the whole pool drains forward one
deterministic claim at a time — the mechanism that also answers "how do
other waiting workers advance".

**Freeze-then-reconfirm (implementation refinement).** A single observation
of the jump condition — and likewise of the done and stuck conditions —
races task retirement: a worker can land its rewinds and flip its idle flag
*between* the least worker's claim (which saw nothing, or a stale pending
minimum) and the idle check (which sees it idle). Acting on that one
observation would make the jump target, the done declaration, and the stuck
diagnosis wall-clock dependent. The implementation therefore arms the
decision on the first observation and acts only when a **re-claim under the
held condition reproduces the same view** (the same pending minimum for the
jump; still nothing pending and unchanged drained-ness for done/stuck). The
second read is complete and final — hence a pure function of the schedule —
because the observed condition freezes the relevant state: idle workers
cannot start anything while another worker is least, and busy workers only
publish above their live clocks, so nothing below the bound can appear
between the two reads.

### Execution task

```go
run execute(t) claimed at gas p by worker w:
    startVersion := DetBlockSTMSnapshotVersion(p, t)
    data, err := core.executeTx(ctx, w, t, startVersion)   // pre-charges, runs EVM
    refund stipends: gasAdmission.RefundGas(w, data.stipendCount * params.CallStipend)
    endGas := core.workerGasConsumed(w)
    if blocking, ok := data.txState.(accessor).TakePendingDep(); ok:
        core.releaseExecutionData(data)                    // never Recorded -> poolable
        handleDependency(t, blocking, p, endGas)           // see Dependencies
    else:
        stage logs, preimages
        dnwk := blockState.Record(t, inc, endGas, readSet, writeSet)
        finalData[t].Swap(data)                            // old data NOT released (immortal)
        entry[t].slot = (Executed, inc, endGas)            // one atomic publish
        under entry[t].mu: publishLog = append(publishLog, endGas)
                          wake dependents (see Dependencies)
        valRewinds.push(endGas, t, point: dnwk)
    core.AddTopLevelGas(w, 1)                              // end-of-task bump: w's own
    workerIdle[w] = true                                   // strictly last (store order)
```

### Validation task

```go
// strict cutoff = claim position p; the worker's clock is parked at p
run validate(t) at cutoff p by worker w:
    ok := blockState.ValidateReadSetAt(t, p, w)     // read set chosen by stamp < p
    if ok: core.AddTopLevelGas(w, 1); retire; return
    if !tryValidationAbort(t, incarnationVisibleAt(p)):  // stale claim
        core.AddTopLevelGas(w, 1); retire; return
    blockState.AppendEstimates(t, abortedInc, p)    // estimates at the cutoff = clock
    entry[t].slot = (ReadyA, inc+1, p)              // one atomic publish
    valRewinds.push(p, t+1, sweep)
    execRewinds.push(p, t, point)
    // The aborted attempt's burn stays charged to its executing worker:
    // budgets are monotone (rev 8, deterministic-executor parity).
    core.AddTopLevelGas(w, 1)                       // uniform end bump: w's next
                                                    // claim (p+1) sees the p-stamps
    retire                                          // idle flag last
```

Bump discipline in one rule (rev 8): **every task bumps +1 exactly once, at
its end, after its publications** — so a worker's own next claim strictly
exceeds everything it published, and the gate always makes progress.
Executions additionally move the clock via the pre-charge and the EVM burn;
validations are otherwise clock-static.

### Dependencies (rev 4 redesign)

When an execution attempt of `t` (claimed at `p`, ended at `endGas`) reports
a pending dependency on `blocker`, the wake stamp must be identical across
runs. Two ingredients (author review point 6, completed with the review
round's reconstructibility fix):

- **Per-tx publish-stamp log.** `entry[blocker].publishLog` is the
  append-only list of the blocker's `Record` stamps. The estimate `t` read
  was visible at `t`'s cutoff `p`, and any publish in `(estimateStamp, p)`
  would have superseded it, so *the* publish `t` is waiting for is the
  blocker's **first log entry ≥ `p`** — computable at any later wall time,
  which is what the single-slot design of rev 3 could not do once the
  blocker aborted again (the reviewed schedule-fork). No change to
  `ErrEstimateDependency` is needed: `p` is the attempt's own cutoff.
- **Entry-lock protocol with `max` stamps.** Under `entry[blocker].mu`:

  ```go
  handleDependency(t, blocker, p, endGas):
      entry[t].slot = (Blocked, inc+1, endGas)       // atomic, before registration
      lock entry[blocker].mu:
          if S := first publishLog stamp >= p; S exists:
              wake := max(S, endGas)
              entry[t].slot = (ReadyW, inc+1, wake)  // self-wake
              execRewinds.push(wake, t, point)
          else:
              entry[blocker].dependents[t] = endGas  // delegate

  // in the blocker's publish path, under its mu, after appending endGas to publishLog:
  for dep, reg := range dependents:
      wake := max(endGas, reg)
      entry[dep].slot = (ReadyW, depInc, wake)
      execRewinds.push(wake, dep, point)
  clear dependents
  ```

  Whichever branch runs, the emitted stamp is `max(firstPublish≥p, endGas)`
  with both operands schedule-deterministic; the lock removes the missed-
  emission window. The author-review "wait until the blocking worker passes
  my gas or finishes" achieves the same branch-determinism in the common
  case, but cannot recover a publish that was superseded before the check
  (the aborts-again race) — the log subsumes the wait, and no task-end
  spinning is needed. If the re-woken attempt reads a *newer* estimate of
  the same blocker, it simply blocks again with a later `p` — convergent and
  deterministic.

  If the wake targets a publish that a later abort has already re-estimated,
  the re-executed attempt re-blocks and re-registers — wasteful but
  deterministic and terminating (each cycle consumes an incarnation of the
  blocker, whose count is finite under the block's conflict structure).

### Termination

Done is declared claim-side. The predicate is **derived**, not stored
(review round): the claimer is least, every worker is idle, both cursors are
exhausted, no pending rewinds or point entries exist at any stamp, and every
slot's live status is `Executed` — summarized by the O(1) `executedCount`
(+1 on publish, −1 on abort; rev 10) rather than a slot scan — which
together imply every claimed validation completed and none failed (a
failure would have left `ReadyA` plus rewinds). The quiescence branch reads live state deliberately
(unfiltered); the store order makes that sound. `stop`/`ctx` short-circuit
every spin loop. After the workers join:

1. Error propagation: first-error-wins via `atomic.Pointer` + `stop`.
2. Assert no dangling estimates (block state check).
3. Build receipts in tx-index order from each tx's final execution data.
   `Failed == true` with `Err == nil` (the tx exhausted its own gas, or
   reverted) is a normal receipt with status = failed. **`data.exec.Err !=
   nil` at this point is a deterministic `TxIndexedError` in tx order**
   (review finding: speculative failures mid-run are retryable via
   validation aborts, but a *final* failed application means the tx fails
   against its true predecessor state — the sequential executor fails such
   blocks, and so must we; the copied BlockSTM loop checks only nil-ness;
   `ErrGasLimitReached` never reaches this point — it hard-errors at the
   claim/execution boundary, see Gas Admission). Then sum `cumulativeGas` in
   tx order and enforce the cumulative `BlockGasLimit` cap.
4. `core.writeBack()`.

`RunResult` metrics: the BlockSTM set plus `TotalSpinWaitTime` from the
claim-gate spin loops.

## Gas Admission

`perWorkerGasAdmission` is reused unmodified. Rev 8 sets the budget
discipline to **monotone, deterministic-executor parity** (author review:
"there are two gas — the sender charge and the worker budget; only the
sender needs refunding"). The tx SENDER is only ever charged the final
execution's gas — receipts are built from the final incarnation's
`GasUsed`, so no budget mechanism is needed for that. The worker BUDGET is
charged the full clock and, with one self-issued exception, never credited:

- Stipend inflation is refunded per attempt (the `commitTx` contract the
  `deterministic` executor also applies; documented as an upper-bound
  alignment — the flat 2300/stipend refund can exceed actual inflation for
  value-CALLs to EOAs).
- Fast-forwards stay charged (Rev 11). Revs 8–10 refunded them in full, on
  the view that the jump is scheduler time, not gas anyone consumed, and
  that an unrefunded far jump would exhaust the jumping worker's budget.
  Under a per-worker gas limit that exhaustion is the intended outcome:
  idle gas time counts toward the limit, as in `deterministic-prebuilt`.
- Everything else — aborted attempts' burn, dependency-dropped attempts'
  burn, the ±1 bumps — stays charged, absorbed by the per-worker
  BlockGasLimit headroom exactly as in the `deterministic` executor (whose
  only refund is the stipend one).

The remaining refund is issued by the worker's own goroutine in its own
task/claim order, so `refunded[w]` is trivially single-writer and
`remaining(w)` is a pure function of the worker's own schedule — no
cross-worker reads exist in the admission at all. (This supersedes revs
4–7's final-executions-only budgeting and its stamped refund ledger.)

**Two exhaustion cases, sharply distinguished (author clarification, rev 5):**

1. **The tx exhausts its own gas limit** (EVM out-of-gas, or any revert):
   `ExecutionResult{Failed: true, Err: nil}` — a **valid result**. It is
   Recorded and receipted normally (receipt status = failed at
   finalization), and its execution gas is consumed from the worker like any
   other attempt.
2. **Consumption exceeds the per-worker budget**: the worker does not
   proceed. The claim loop checks `remaining(w) ≥ gasLimit(t) + TxGas`
   before claiming an execution (the pre-charge headroom keeps the claim
   check and the execution-time gas pool consistent); on failure it
   raises a deterministic `TxIndexedError` — the block is not valid. A
   budget-exhausted `RemainingGas` error inside the check maps to the same
   indexed failure. As a backstop, a pool-starvation error surfacing from
   `ExecuteTx` (the gas pool built from `remaining`) is detected by
   `isPoolStarvation` — which matches both the libevm sentinel via
   `errors.Is` and coreth's module-distinct, same-text sentinel by message —
   the attempt is released **without being Recorded**, and the same
   deterministic error is raised. A pool-starved empty run can never
   masquerade as a successful zero-write execution (the silent-divergence
   hole found in review; sentinel coverage fixed in round 3).

`remaining(w)` is a pure function of the schedule, so the error is
deterministic. Accepted property (rev 8, identical to the `deterministic`
executor's semantics): speculative burn — re-executions and dropped
attempts — counts against the worker budget permanently, so a
conflict-heavy but valid block can in principle exhaust a worker's budget
and hard-fail where the sequential executor would accept it. The per-worker
budget of a full BlockGasLimit provides the headroom that makes this rare
in practice (a worker's final share is a fraction of the limit), and the
finalization-time cumulative cap remains the consensus guard for genuinely
over-limit blocks.

Validation reads never advance any clock; see Non-Goals and Open Questions
for deterministic validation charging as future work.

## Determinism Argument

By induction over the serialized claim sequence. Claim `k` occurs at a
position `(p_k, w_k)`; `p_k` is a function of `w_k`'s prior task history
(clock deltas are EVM-deterministic given each task's snapshot and inputs,
plus deterministic pre-charges, bumps, and fast-forwards). The claim's
decision consumes: claim-side state (a pure function of claims `1..k−1`),
the stamped state with stamp `< p_k` (a pure function of prior tasks), and —
in the quiescence branch only — unfiltered state whose stability is
guaranteed by the gate plus the idle-flag store order. Admission errors
depend on `remaining(w)`, a pure function of the worker's own schedule
(monotone clock, self-issued stipend refund). Store reads inside tasks are filtered by the
same cutoffs; dependency wakes and validation read-set selection are stamped
functions of deterministic quantities. Hence task assignment, snapshots,
publish stamps, incarnation counts, abort points, and final state are all
reproducible given `(block, workers, configuration)`. Wall-clock metrics
remain nondeterministic and feed no control flow.

## Implementation Steps

All new files unless explicitly marked. The single edit to an existing file
is step 6's three-line `FactoryByType` case (purely additive); everything
else, including the new `DefaultRuntimeBuilder` method, lives in new files.

### Step 1 — Snapshot packing + block state skeleton

`graft/coreth/core/parallel/statedb_deterministic_block_stm_block_state.go`

- `DetBlockSTMSnapshotVersion(gas, readerTx)` + decoders; txCount ≤ 65 535
  guard. Entry versions reuse `BlockSTMVersion` and its decoders.
- Entry/column/history types with sorted-insert-by-txIndex,
  append-by-gas-with-monotonicity-assert, `contributionBefore(gas)` per
  column.
- Struct: `statedb`, `txHashes`, `objectStates sync.Map`,
  `baseline *stateReaderCache`, per-tx `writtenKeys`, per-tx stamped
  read-set lists, `logsByTx`/`preimagesByTx`, constructor guards.
- `Read`/`Exists` per the visibility rule, the decreasing-order balance fold,
  EIP-6780 existence gating; `Logs`; `AddLogs`/`AddPreimages`;
  `ApplyWriteSet` panic; `BlockState` compliance var.

Tests: visibility matrix (gas × txIndex, incl. low-gas/high-tx invisibility);
A-then-B mid-gas incarnation read; retract fall-through **including
all-retracted balance → baseline, not Set(0)** (review regression);
estimate supersession; balance folds — Set early-termination, delta merging
in decreasing order equals the increasing-order reference, exact cancel,
estimate-blocked walks, estimate-cleared-by-higher-Set, out-of-gas-order
publications; baseline fallbacks.

### Step 2 — Publication, estimates, validation, finalization

Same file. `Record` (retract diffing + `didNotWriteNewKeys`),
`AppendEstimates`, `ValidateReadSetAt` + interface `ValidateReadSet`,
`HasDanglingEstimates`, `WriteBack`/`Commit`, `preloadWrittenAccounts`.

Tests: retract/livelock regression; stamped read-set selection; validation
version+value checks incl. the delta-below-latest regression; **cross-tx
destruct-then-read validation passes** (the intentional divergence);
finalization folds and dangling-estimate rejection; EIP-6780 ports.

### Step 3 — Runtime builder hook

`graft/coreth/core/parallel/blockexecutor_runtime_deterministic_block_stm.go`
— `func (b DefaultRuntimeBuilder) NewDeterministicBlockSTMRuntime()
(*Runtime, error)` constructing the new block state. The
`RuntimeBuilder` interface is not widened; the factory type-asserts an
extension interface.

### Step 4 — Scheduler

`.../deterministic_block_stm_scheduler.go`

- `detTxEntry` (packed atomic slot, publish log, dependents),
  `detRewindLog` (lock-free MPSC push + claimer-private stamp-heap,
  play-once absorption, O(1) min peek), frontier cursor pairs
  (`execBase`/`execPending`, `valBase`/`valPending`; validation scan bounded
  by the execution frontier, resumes past each consumed candidate),
  `executedCount`, effective-status interpretation, `nextTask`
  (validation-below-execution-frontier rule, strict claim-position cutoffs,
  admission check with pre-charge headroom, relaxed fast-forward, derived
  done), lock-guarded status transitions, `blockOnDependency` +
  publish-path wake, mandated store order ending with the idle flag.

Tests: single-worker sequential degeneration; claim serialization/tie-break;
effective-status matrix incl. `ReadyA` vs `ReadyW` reconstruction and the
`Blocked→ReadyW` double-invisible case; point vs sweep rewind consumption;
validate-or-execute and fresh-vs-reexec races driven both ways; dependency
stamp equality across interleavings **including the blocker-aborts-again
race** (publish-log regression); fast-forward under the relaxed condition
(busy-below-target worker forces wait; idle-below-target worker does not);
worker-budget exhaustion at claim raises a deterministic error while
tx-own-limit exhaustion flows through as a normal `Failed` result; done
detection.

### Step 5 — Executor

`.../deterministic_block_stm_executor.go`

- `DeterministicBlockSTMExecutor` wrapping `executorCore` +
  `perWorkerGasAdmission` + scheduler + block state (type-asserted).
- Worker loop and task bodies per the sketches; monotone per-worker
  budgeting (stipend refund only); Recorded-TxnState
  immortality (only dependency-dropped attempts
  are released); first-error-wins shutdown (atomic first-error pointer +
  stop flag) with a worker defer that recovers panics into the run error
  and stores `workerIdle` then `workerDone` strictly last, so a dying
  worker never wedges peers' gate or quiescence checks (no BlockSTM-style
  `inFlight` counter is needed); finalization (exec.Err in tx order,
  cumulative cap, `writeBack`); `RunResult` metrics.
- Constructor guards: worker/tx counts vs 2^16, non-nil `TxnStateFactory`
  (Base and Delta both accepted).

### Step 6 — Registration and factory

New file `.../deterministic_block_stm_factory.go`: the
`ExecutorTypeDeterministicBlockSTM = "deterministic-block-stm"` const, the
extension-interface assert, the factory; plus the one additive
`FactoryByType` case in `executor.go` (deferrable — tests can pass the
factory directly).

### Step 7 — Executor-level tests

- **Equivalence** vs `newSequentialExecutor`: state root, per-tx `GasUsed`,
  `CumulativeGasUsed` on RMW conflicts, same-tx create/destruct (EIP-6780),
  delta hot-key workloads; `-race`; workers ∈ {1, 2, 4}. Cross-tx
  destruct/re-create is pinned against the deterministic store's documented
  semantics plus run-to-run determinism instead — the last-writer-wins
  reference store leaks non-balance reads after a cross-tx destruct and is
  not a valid oracle there.
- **Schedule determinism**: repeated runs and hook-forced adversarial
  interleavings assert identical per-tx publish stamps, incarnation counts,
  estimate events, and task→worker assignment.
- Dependency-race determinism (both wall orders, incl. aborts-again);
  cancellation; tx-limit-exhaustion equivalence with sequential (failed
  receipt, same gas); deterministic worker-budget hard error; deterministic
  final-`exec.Err` failure; fast-forward liveness.

### Step 8 — Bench and e2e wiring (done, additive)

Landed:

- End-to-end equivalence vs sequential through the production `Process`
  path: `TestParallelExecutorsMatchSequentialEndToEnd` in
  `graft/coreth/core/state_processor_test.go` (delta w1/w2/w4, base w4;
  insertion validates state/receipts roots against serially-built headers).
- Reexecution presets `parallel-deterministic-block-stm-base`/`-delta` in
  `tests/reexecute/c/vm_reexecute.go`, plus the
  `firewood+parallel-deterministic-block-stm-delta` config in
  `scripts/reexec_repacked.sh` (replays sequential-fill blocks, like
  `block-stm`).
- Microbench matrix: `deterministic-block-stm_{base,delta}_w{1,2,4,6,8}`
  executor cases in `tests/microbench/benchmark_test.go`, and the
  per-packing executor map in `tests/microbench/repack_e2e_test.go`, where
  it replays the cross-worker packings (`cross_worker_foldwaw`,
  `cw_lazyopen75`) alongside `deterministic` and `deterministic-prebuilt` —
  comparing re-execution counts and claim-gate spin overhead against those
  and the `block-stm`/`sequential-validate`/serial cells.

## Open Questions

1. **Claim-scan cost.** RESOLVED (rev 10, profiling-driven): rewind
   absorption is play-once out of a stamp-ordered buffer with an O(1) min
   peek, the validation scan is bounded by the execution frontier and
   resumes past each consumed candidate, and drained is an O(1) counter
   check. Per-round cost is flat (~80–120ns) in block size and rewind
   backlog — formerly up to ~12.5µs on pathological shapes — worth +16–18%
   end-to-end on wide multi-thousand-tx blocks at 16 workers. The remaining
   high-worker-count gap to `block-stm` is gate hand-off wait, not claim
   logic.
2. **Deterministic validation charging.** Charging validation reads to the
   clock requires stamping failure publications at end-of-task clock rather
   than the claim cutoff, plus a per-incarnation validation-claim guard
   (concurrent validations become possible once the gate un-pins mid-task).
   An experimental prototype, since removed, charged k gas per recorded read
   BEFORE validating (via the store's `RecordedReadCountAt`) and stamped
   failure publications at the post-charge clock, preserving
   publish-while-clock==stamp; results stayed exact but exact SCHEDULE
   reproducibility was relaxed — duplicate re-validations became
   interleaving-dependent. Measured: neutral-to-negative on conflict
   workloads (un-pinning breaks the cheap same-worker validation cascade
   and converts pinned time into gate hand-off wait) and first positive
   only at very large read sets (~+4% at ~1000-entry validation walks,
   16 workers, warm-SLOAD pricing; larger charges always hurt by inflating
   clock spread). A production design needs the claim guard plus a
   deterministic charge schedule; until then validation is clock-static.
3. **Gate pinning by clock-static validations.** A claimed validation pins
   the gate for its wall duration. Accepted for v1; a validation pre-charge
   would change the version stream and belongs with open question 2.
4. **Retention.** Append-only columns plus immortal read sets grow with
   total attempts (tail risk ~tens of MB on pathological abort cascades). A
   safe GC exists — entries that are not the highest-stamped strictly below
   `min` over all workers' clocks can never be selected — but is deferred.
5. **BlockSTM-visibility prebuilt executor.** Schedules recorded from this
   executor need a new prebuilt variant (write sets visible at execution
   end, validations costing 1–2 gas); the existing sequential-validation
   `PrebuiltScheduleExecutor` cannot replay them. Author review sizes the
   delta as small.
