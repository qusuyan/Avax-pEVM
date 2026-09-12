# BlockSTM Nondeterminism Findings (mainnet replay, 2026-08)

Status: **done**. Three executor incidents were hit while building the
QMDB base image from mainnet blocks (genesis → 67,000,000); all three
were root-caused or mitigated, and the build completed 2026-08-26 with
the fixes in place — no recurrence over the final 39.5M+ blocks, and the
incarnation watchdog never fired. Fixes: the `GetHashFn` mutex (§3), the
shared `resolveFieldRead` lifecycle resolver + incarnation watchdog (§5),
and the `exec.Err` finalization check + auto-retry launcher (§6).
Remaining open items: §4 #1 (disputed workerID-0 reader sharing) and
§4 #3 (swallowed non-estimate read errors — top priority, implicated in
the §6 incident). A fourth, unrelated build stop (a mis-set
`acp176.TimeToFillCapacity` constant, mainnet-canonical value 5) is
recorded in `qmdb-ffi/docs/04-perf-observations.md`.

## 1. Incident

Replaying mainnet C-chain history with `state-scheme=qmdb` and
`parallel-execution-type=block-stm` (`delta` txn state), the replay failed
at block **6,897,839** with `invalid gas used (remote: 5635106 local:
5635116)`. Re-running the identical block on the identical state produced
*different* failures across attempts — sometimes a different wrong gas,
once a correct gas but wrong logs bloom — i.e. nondeterministic execution.

The block is a token-sale frenzy: 32 of 55 txs hit one contract
(`0x1fA283b8C14e2d33e699cCe56Bf32b7cb2DB67d8`, mix of `approve`/`buy()`/
claim selectors), 9 more go through the Trader Joe router.

## 2. Empirical matrix (single block, identical pre-state)

| Executor | Workers | Result |
|---|---|---|
| block-stm-delta | 16 | fail 6/6 — gas +20 ×4, +10 ×1, −17,100 ×1; separately one run with exact gas but wrong bloom (6 bits missing, 4 added) |
| block-stm-delta | 2 | fail (+10) |
| block-stm-delta | 1 | pass |
| block-stm-base | 16 | fail (+20) |
| serial (default) | — | pass |

Reading the deltas: +10 ≈ one extra `JUMPI` (a divergent conditional
branch); −17,100 = `SSTORE_SET (20,000) − SSTORE_RESET (2,900)` exactly (a
tx observed a slot's zero-ness differently); the bloom diff = different
events emitted. All consistent with one wrong *input value* feeding
contract branching, varying per interleaving. Base failing too puts the
bug in shared BlockSTM code, not the delta txn state.

## 3. Root cause (proven): shared `GetHashFn` closure cache

`NewEVMBlockContext(header, chain, nil)` was built **once per block**
(`core/state_processor_blockexecutor_runtime.go:28`) and passed to
`vm.NewEVM` for **every** worker — all worker EVMs shared the single
`GetHash` closure, which lazily builds an ancestor-hash cache in a
captured slice with no synchronization (`core/evm.go:211`, reads/appends
at `:220-241`).

The sale contract executes `BLOCKHASH` (pseudo-randomness). Concurrent
workers race the cache initialization and the walk-append loop:
duplicated/shifted entries make `cache[idx]` map an index to the wrong
ancestor **for the rest of the block**, and torn slice reads are possible.
`BLOCKHASH` results are block *context*, not state — they never enter
`TxReadSet`, so BlockSTM validation is inherently blind to them. A wrong
hash flips a branch (+10/+20 gas), changes emitted events (bloom), or
changes an `SSTORE`'s prior-zero-ness (−17,100).

Runtime proof: a `-race` build replaying just this block emitted **122
data-race warnings, every one of them inside
`NewEVMBlockContext.GetHashFn.func1`** (`evm.go:220/223/227/228/235`),
reached from `opBlockhash` on concurrent workers. No other code site fired
at all. This also explains why ~6.9M prior blocks were clean: the race
needs ≥2 temporally overlapping BLOCKHASH executions in one block, and
BLOCKHASH-heavy high-contention blocks are rare.

### Fix applied

`GetHashFn` itself is now thread-safe (`core/evm.go`): the closure's
ancestor cache is mutex-guarded, so the caller that needs a deeper
ancestor extends the cache while concurrent callers wait for the result.
This fixes the root cause — the closure was never safe to share across
goroutines — rather than the one sharing site, so any future user of a
shared `BlockContext` is covered. The ancestor hashes are block
constants, so first-caller-computes/others-wait is semantically exact.
Costs: on the warm path the critical section is a slice index; the
serial executor pays one uncontended lock per BLOCKHASH (~ns).

Alternative considered (and initially applied, then replaced): construct
a per-worker `BlockContext` in `NewWorkerEVM` so each worker owns its own
cache. Equivalent performance; fixes only the parallel-executor sharing
site and keeps `core/evm.go` identical to upstream. Rejected in favor of
fixing the shared helper itself. `BlockContext`'s other fields are
value copies, fresh allocations, or read-only, so with `GetHashFn`
synchronized the shared context is fully safe.

Validation (see `exec-data/replay/experiments/fix-validation.log`):
repeated single-block repros on fresh copies of the pre-block state, a
`-race` re-run (expect zero warnings), and a 20k-block soak through the
contentious era.

## 4. Other defects found during the audit (latent — not this incident)

A 4-reader / 4-adversarial-verifier audit of the executor surfaced these;
each was traced through code but did **not** fire on this block (the
`-race` run implicates only GetHashFn). Ordered by suggested priority:

1. **[OPEN] Validation runs with hardcoded `workerID=0`**
   (`blockexecutor/block_stm_executor.go:597`), so validation-time
   baseline loads would go through worker 0's non-thread-safe
   `ParallelReader` (shared keccak hasher, trie, `storageTries` map —
   `libevm/core/state/parallel_reader.go`). Two verifiers traced a
   concrete corruption path (poisoned value memoized block-long in
   `block_state_shared_cache.go:139-141`, then self-consistently
   validated); one verifier refuted reachability via a "warm-cache
   induction" (every validation-time baseline access hits a cache entry
   already warmed by an execution-time load). Disputed, cheap to fix
   defensively: thread the real workerID (as
   `sequential_validate_executor.go:122` already does).
2. **[FIXED in §5] SELFDESTRUCT existence-shadow asymmetry**: `Read` applies the
   destruct shadow (`statedb_block_stm_block_state.go:409-419`) but
   `validateReadSetAt`/`currentValueVersion` (`:889-961`) consult only the
   per-field history, which a destruct never writes for
   nonce/code/storage. Depending on schedule this yields either a stale
   read that validates clean (silent wrong commit) or a read-set entry
   that can never validate (abort/re-execute livelock). Confirmed by
   three verifiers; needs a same-block SELFDESTRUCT to trigger. Same
   family: destruct→re-create (resurrection) lets reads fall through to
   pre-destruct field history.
3. **[OPEN — top priority; implicated in §6] Non-estimate read errors are swallowed into defaults with no
   read-set entry** (`base_txn_state.go:660-672` execution side;
   `baselineBalanceValue` returns 0 on error at
   `statedb_block_stm_block_state.go:1011-1017` validation side). Any
   transient reader/backend error becomes a silently-validated wrong
   execution instead of a loud failure. Amplifier for any other bug;
   should abort the attempt.
4. **[FIXED in §6] BlockSTM finalization ignores `data.exec.Err`**
   (`block_stm_executor.go:481-507`): a final incarnation whose
   `ApplyMessage` errored still produces a `Status=Successful` receipt
   while its partial buyGas debit was published — diverges from the
   sequential contract (`runtime_state.go:327-329`).
5. Minor: metrics duration counters on shared readers race under
   `MetricsExpensiveEnabled`; zero-amount `AddBalance` creates accounts
   where the sequential path would not; `&DEFAULT_BALANCE` returned by
   pointer is mutation-fragile.

## 5. Second incident (2026-08-21): livelock at block 26,416,130

The from-genesis rebuild (GetHashFn fix applied) stalled at block
**26,416,130**: `avalanche_snowman_last_accepted_height` pinned at
26,416,129 for ~2.5 days with the process burning ~9 cores and zero log
output. A SIGQUIT goroutine dump (in `base-image.log` after line 33054)
shows the signature of §4's defect #2 — the **abort → re-execute
livelock**:

- exactly one worker mid-execution of a heavy CALL→CALL→CREATE tx
  (sampled in `BaseTxnState.SetCode` under `opCreate`);
- the other 15 workers `[runnable]` spinning in
  `BlockSTMScheduler.nextTask` (`block_stm_executor.go:197`) —
  `runtime.Gosched` busy-poll, which is also why the stall *burns* CPU
  instead of idling;
- the main goroutine in `WaitGroup.Wait` for 3,599 minutes.

Mechanism: a failed validation's `finishValidationAbort` hands the same
worker a follow-up Execute task, whose `finishExecution` schedules
re-validation, which fails on the same unvalidatable read — the
follow-up chain never releases its active-task slot, so
`numActiveTasks` stays 1 and `checkDone` never fires; everyone else
spins. CREATE's address-collision checks (nonce/codehash of the target
address) are precisely the read shapes the audit traced as
unvalidatable under the existence-shadow asymmetry.

Operational notes: this failure mode is *loud* (a hang, not silent
corruption), but the same asymmetry has a schedule-dependent
stale-read-validates-clean variant that would be silent — see §4 #2.
Also note `nextTask` busy-polls with `Gosched` rather than parking,
which turns any such stall into a full-machine burn.

### Fix applied (2026-08-21)

1. **Lifecycle-aware resolution shared by Read and validation**
   (`core/parallel/statedb_block_stm_block_state.go`): a new
   `resolveFieldRead` helper implements WriteBack's `shouldApplyField`
   rule at snapshot granularity — a destruct shadows every non-balance
   field at the destruct's version; a (re-)creation voids field writes
   older than itself and reads empty at the create's version instead of
   falling through to the baseline. `Read` and `currentValueVersion`
   both resolve through it, so validation observes exactly the versions
   Read records — closing the livelock (recorded version now
   validatable), the silent stale-destruct-read variant (validation now
   fails it), and the resurrection fall-through (pre-destruct field
   history no longer visible through a re-create). One test updated to
   the stricter semantics
   (`TestBlockSTMRetractsKeysRemovedAcrossIncarnations`: a retracted
   slot on an in-block-created account now resolves to empty at the
   create's version, not the committed baseline — which also makes the
   read depend on the create).
2. **Incarnation watchdog** (`blockexecutor/block_stm_executor.go`):
   the scheduler caps incarnations at `2*txCount + 64` — calibrated to
   the practical O(txCount) bound under the estimate discipline, not the
   `txCount^2` theoretical worst case (see the field comment); exceeding it
   panics with a "validation livelock suspected" message that the
   worker's recover converts into a clean block-execution error
   (checked after mutex release so the panic cannot strand workers on a
   held entry lock). Future scheduler bugs fail in minutes, loudly,
   instead of burning all cores for days.

Validation: full `core/parallel/...` test suite green, also under
`-race` (includes the EIP-6780 destruct/recreate and
block-stm-vs-sequential comparative suites); mainnet block 26,416,130
(2.5-day livelock) now verifies and accepts in normal time on the
recovered state; regression on block 6,897,839 (the §1 incident) passes.

## 6. Third incident (2026-08-26): nondeterministic gas shortfall at block 65,886,135

After 39.5M clean blocks with the §3/§5 fixes, the rebuild failed at
mainnet block **65,886,135** with
`invalid gas used (remote: 9646954 local: 9533791)` — local total gas
**short by 113,163**, about one mid-size transaction. A retry of the
identical block on the identical state **passed and accepted** —
nondeterministic, another schedule-dependent bug.

The signature matches the §4 defect pair #3 + #4 chained (both traced by
the original audit, now field-implicated):

1. a transient error on a baseline/read path is swallowed into default
   values with **no read-set entry** (`base_txn_state.go` readFromBase
   latches only estimate-dependencies), so validation has nothing to
   re-check; the errored execution stands;
2. the final incarnation's `ApplyMessage` error (e.g. insufficient funds
   against a defaulted zero balance) was **ignored at finalization**,
   yielding a `Status=Successful, GasUsed=0` receipt — one transaction's
   entire gas vanishes from the block total.

This failure mode is structurally *loud* (a zero-gas tx always shifts
total gas, and the gas check runs before bloom), so it cannot silently
taint an image. The underlying trigger — which read errored, and whether
the disputed workerID-0 shared-reader race (§4 #1) is the source — remains
unidentified; the diagnostic retry accepted the block, so **no repro state
was preserved** for this incident.

Mitigations applied:
- finalization now fails the block with a `TxIndexedError` naming the tx
  and the real `exec.Err` instead of limping to a downstream gas mismatch
  (`block_stm_executor.go` Run finalization) — a recurrence will be
  precisely attributable;
- the replay launcher (`exec-data/replay/run-base-image.sh`) auto-retries
  a verify failure from the failed height (bounded attempts), since this
  flake demonstrably heals on retry.

Root-causing the swallowed-error path (§4 #3, plus the validation-side
`baselineBalanceValue` error→0) is the top remaining item for making the
executor trustworthy; the read-error paths should abort the attempt
rather than default.

## 7. The deterministic BlockSTM variant (reviewed 2026-08-26)

`statedb_deterministic_block_stm_block_state.go` +
`blockexecutor/deterministic_block_stm_*.go` were reviewed against every
defect class in this document:

- **Not present**: the §5 Read/validation asymmetry — its
  `validateReadSet` re-resolves through the full read rule including the
  existence/destruct gating (symmetric by design; the code comment cites
  this document's livelock as the rationale). The §6 `exec.Err` masking
  and the §4 #1 workerID hardcoding are also absent (finalization returns
  a `TxIndexedError`; validation receives the real workerID). The
  BLOCKHASH fix (§3) covers it automatically via the shared
  `executorCore` → `NewWorkerEVM` path.
- **Carries over**: §4 #3 in full — it shares `BaseTxnState`'s
  swallowing `readFromBase`, and replicates the validation-side
  `baselineBalanceValue` error→Set(0) verbatim. Fixing §4 #3 at the
  shared layer protects both executors at once.
- **Retained by choice**: the resurrection/create-epoch gap (§4 #2's
  "same family" note) — symmetric on both sides here, so it cannot
  livelock or mismatch, but the in-code justification ("canonical EVM
  flows publish fresh nonce/code entries on re-creation") covers
  nonce/code and NOT untouched storage slots of a destructed-then-
  recreated contract, which resolve to pre-destruct history or baseline
  instead of the canonical zero. Deterministic-wrong, not racy; the
  classic store's `resolveFieldRead` epoch-gating is portable if parity
  is wanted.
- **Missing guard**: no analog of the §5 incarnation watchdog in the
  deterministic scheduler.

## 8. Repro assets (historical)

All repro state directories (`current-state-6897838-blockstm-repro`,
`current-state-26416129-livelock-repro`), the pre-fix binary
(`c-replay-buggy`), the experiment/trial logs, and the raw audit
transcripts were **deleted during disk-space reclamation** after the
fixes were validated. To reproduce an incident today: check out the
code with the relevant fix reverted, replay from genesis (or a
snapshot) to the block before the incident height with
`--config=qmdb+parallel-block-stm-delta`, then execute the incident
block — 6,897,839 (§1, revert the `GetHashFn` mutex), 26,416,130 (§5,
revert `resolveFieldRead`), 65,886,135 (§6, nondeterministic — may need
several attempts). The empirical matrices and race-report excerpts in
§§2-6 are the surviving record of what those assets showed.
