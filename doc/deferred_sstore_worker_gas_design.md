# Deferred SSTORE Worker-Gas Accounting Design

## Status

Implemented for the `deterministic`, `deterministic-block-stm` and
`deterministic-prebuilt` executors, and for the schedule-emitting packing
policies in `tests/repack` (see [Block building](#block-building)).
Repacked chains built before this change carry schedules laid out for the old
clock; they still replay (see
[Prebuilt-schedule executor](#prebuilt-schedule-executor)) but have to be
rebuilt to benefit.

Two items are left open: the least-gas worker is no longer the worker with
the most budget, and the gas-weighted parallelism metrics are not on the
deferring clock. See [TODO](#todo).

This design replaces, for `SSTORE` in the deterministic executors, the
fixed scheduler-accounting charge of
`doc/done/write_deferred_root_worker_gas_accounting_design.md`, and it changes
when per-worker gas admission happens relative to
`doc/done/per_worker_gas_admission_design.md`.

## Problem

The deterministic executors schedule by each worker EVM's cumulative
top-level gas (`TopLevelGasConsumed`). That number is used as a clock: the
worker with the least gas takes the next task, and MVCC versions and
completion positions are derived from it. For per-worker gas admission the
same number is also the worker's budget meter.

A clock should advance in proportion to the time a worker spends. For most
opcodes gas does that reasonably well. For `SSTORE` it does not. Measured
per-instruction latency on the `tests/microbench` read-write workload (serial
executor, clock-read overhead subtracted):

| Instruction | Gas | Mean latency | ns per gas |
| --- | --- | --- | --- |
| typical stack or arithmetic opcode | 3 | about 60 ns | about 21 |
| `SLOAD`, cold | 2100 | about 6.5 µs | about 3.1 |
| `SSTORE`, warm slot, empty to non-zero | 20000 | about 2.4 µs | about 0.12 |
| `SSTORE`, warm slot, non-zero to non-zero | 2900 | about 2.5 µs | about 0.85 |

A warm `SSTORE` takes about as long as 100 gas of ordinary work, but
advances the clock by up to 20000. In the same workload `SSTORE` accounted
for about 88% of the gas and about 12% of the time. A worker that executes a
write-heavy transaction therefore looks far busier to the scheduler than it
is, and the schedule is built around time that nobody spends.

Most of an `SSTORE`'s price pays for trie updates and root hashing, which
happen after the block has executed. That work is real and the sender must
pay for it, so the gas cannot simply be dropped: it has to count against the
worker's budget without counting on its clock.

## Goal

- An `SSTORE` advances a worker's clock by roughly the time it takes.
- All of the gas an `SSTORE` charges still counts against the budget of the
  worker that executed it.
- What the sender pays, receipts, refunds, gas left and state are unchanged.
- Executors that do not schedule by the worker gas clock behave exactly as
  before.

## Non-Goals

- Changing how any opcode other than `SSTORE` is accounted. (`LOG0`-`LOG4`
  were later split the same way; see [libevm mechanism](#libevm-mechanism).)
- Changing consensus gas in any way.
- Accounting for trie hashing or commit work on the worker clock.

## Design

### How an SSTORE is split

Every `SSTORE` is charged in full to the executing contract, as before. The
clock, however, advances only as it would for an `SLOAD` of the same slot:

- **Cold slot** (EIP-2929: the transaction has not touched it yet): by what
  the `SSTORE` is charged for the cold access, 2100 gas, which is the price
  of a cold `SLOAD`. Pricing an `SSTORE` reads the slot, and reading a slot
  for the first time is work done during execution.
- **Warm slot**: by 100 gas, the price of a warm `SLOAD`
  (`WarmStorageReadCostEIP2929`).

In neither case does the clock advance by more than the `SSTORE` charges.
What remains of the price is *deferred*: it does not advance the clock.

| `SSTORE` | Price | Clock | Deferred |
| --- | --- | --- | --- |
| cold slot, empty to non-zero | 22100 | 2100 | 20000 |
| warm slot, empty to non-zero | 20000 | 100 | 19900 |
| warm slot, non-zero to non-zero | 2900 | 100 | 2800 |
| cold slot, value unchanged | 2200 | 2100 | 100 |
| warm slot, value unchanged | 100 | 100 | 0 |

The clock and the deferred amount always add up to the full price.

A cold `SSTORE` does not advance the clock by the cold access charge plus the
warm amount. A cold `SLOAD` costs 2100 in place of the warm 100, not on top of
it, and the `SSTORE` follows the same rule so that the two opcodes agree on
what touching a slot costs in time.

### libevm mechanism

The split is made in the interpreter and is opt-in per EVM, so that it
cannot affect an executor that does not ask for it.

- `EVM.SplitGasCost()` enables it for the EVM's lifetime. It takes no
  amounts: for `SSTORE` both clock advances are the `SLOAD` prices above.
- `EVM.DeferredTopLevelGas()` returns the cumulative deferred gas. Like
  `TopLevelGasConsumed` it never decreases and survives `Reset`. Unlike it,
  it is only read by the goroutine that owns the EVM, between runs.
- A dynamic gas function whose price is partly deferred work reports its
  clock gas on the EVM (`reportClockGas`), the way the call gas functions
  report the gas they forward. The interpreter clears the report before every
  dynamic gas function, keeps a reported amount on the clock, and defers the
  rest. The `SSTORE` gas function reports the `SLOAD` price, as it already
  decides whether the slot is cold when it prices the opcode.
- `LOG0`-`LOG4` report clock gas too: their memory expansion plus
  `57 + 3·topics + 1 per 32-byte word of data`, calibrated from per-opcode
  latencies measured on a mainnet replay (see `core/vm/clock_gas.libevm.go`
  in libevm). The rest of a `LOG`'s price, which pays for receipt data, is
  deferred like the rest of an `SSTORE`'s.

Gas is deferred whenever an `SSTORE` is charged for, whether or not its write
takes effect: it stays deferred if the frame later reverts, and an `SSTORE`
rejected inside a static call defers its gas too, because the gas is spent
either way. An `SSTORE` that is never charged (the contract cannot afford it,
or has too little gas left for the reentrancy sentry) defers nothing.

"Cold" here is the EIP-2929 notion: the slot is not yet in the transaction's
access list. It is deterministic and already computed. It is not the same as
"not yet loaded from disk": a slot named in a transaction's access list is
warm without having been read, and a cold slot may be served from the
block-wide reader cache if another transaction loaded it.

### Charging deferred gas to the worker

`executorCore.executeTx` measures how much the worker EVM deferred during an
execution and hands it to the gas admission when the execution ends
(`gasAdmission.DeferGas`). So the gas is charged:

- at the end of the execution that consumed it,
- to the worker that ran that execution,
- whatever the outcome, including an execution that ends in an error.

For per-worker admission, deferred gas lowers the worker's limit instead of
advancing its clock, as if the worker had consumed it at the very end of its
timeline:

```text
remaining = (limit - deferred) - (clock - refunded)
```

For the shared pool, `DeferGas` does nothing. The pool is charged each
transaction's consensus gas at commit, which already includes it.

**Re-execution.** The deferred gas of an execution stays charged even if
validation later rejects that execution and the transaction runs again. The
second execution is charged on top. This matches what already happens to the
clock gas of a rejected execution, and keeps budgets monotone.

### Which executors opt in

`executorCore.splitGasCost()` enables deferral on every worker EVM. It is
called by the constructors of:

- `deterministic`, and with it `deterministic-shared-gas`, which is the same
  executor with the shared pool. Its clock changes; its admission does not.
- `deterministic-block-stm`.
- `deterministic-prebuilt`.

`sequential`, `sequential-validate`, `sequential-validate-mvcc`, `block-stm`
and `informed` do not call it. Their worker EVMs count `SSTORE` in full and
never defer anything.

### A transaction is admitted once

Per-worker admission used to check a transaction twice.

1. When a worker starts executing it, the worker's remaining gas is passed to
   `ExecuteTx` as the gas pool, which requires the transaction's whole gas
   limit to fit.
2. In `commitTx`, the transaction's gas limit was compared with the
   executing worker's remaining gas again.

The second check was written for the shared pool. There it is the real
admission: nothing has been deducted yet, so "does the gas limit fit in what
is left" is the block rule, and the gas used is consumed on the next line.
With per-worker admission nothing is deducted at commit, because the
worker's clock already advanced during the execution. So the same comparison
asked whether the whole gas limit still fits *after* the transaction has
been charged for what it used.

Example: one worker, three transactions that each use 43,109 gas and have a
100,000 gas limit.

| Block gas limit | `sequential` | `deterministic`, 1 worker, with the commit check |
| --- | --- | --- |
| 186,218 | accepted | rejected |
| 229,328 | accepted | rejected |
| 229,329 | accepted | accepted |

`sequential` needs the first two transactions in full and then room for the
third's limit. With the commit check, `deterministic` needed all three in
full and then the third's limit again.

Besides counting the transaction twice, the commit check counted whatever
else the executing worker had run since, and when validation ran on another
worker it read the executing worker's budget while that worker might be in
the middle of an execution, so its outcome could depend on timing.

None of this showed while two or more workers shared a block evenly: each
carried about `1/W` of the gas, which left more than a gas limit of slack.
Deferral removes the even split (see [TODO](#todo)), which is how the
problem surfaced.

The commit check is now part of the admission (`gasAdmission.ConsumeGas`
receives the transaction's gas limit):

- The shared pool checks the gas limit and consumes the gas used, as before.
- Per-worker admission does nothing at commit. The check at the start of the
  execution is the admission. A transaction cannot use more than its gas
  limit, so the worker's budget cannot be overrun afterwards.

`deterministic-block-stm` never went through `commitTx`. It admits when a
worker claims a transaction and is unaffected.

### Prebuilt-schedule executor

The prebuilt executor replays a schedule that pins every task to a worker
and a start gas, and fast-forwards a worker's clock to each task's scheduled
start. That fast-forward counts against the worker's budget.

Schedules built before `tests/repack` was aligned with this design (next
section) are laid out with gas that counts `SSTORE` in full. Such a schedule
places the next task on a worker after all of the gas the previous one
consumes, so after an execution the worker reaches the next start short by
at least what the execution deferred.
Fast-forwarding over that gap and also lowering the limit by the deferred
gas would count the same gas twice.

So in this executor only, an idle span that the schedule makes a worker skip
absorbs that worker's outstanding deferred gas: the span is refunded up to
the amount not yet absorbed (`absorbDeferredGas`). For a schedule laid out
with full `SSTORE` gas, a worker's remaining gas at the start of each of its
tasks is then what it was before this change. Deferred gas that no idle span
follows stays charged against the limit.

This keeps schedules laid out for the old clock replayable. It does not
make them better, because their positions still assume the old clock. Two
properties of replaying one should be kept in mind:

- The equivalence with the old behaviour covers gas admission only, and
  assumes that validations do not re-execute. A re-execution ends at a lower
  clock than before, so its commit becomes visible to tasks the schedule
  placed inside that difference.
- A worker's clock now advances slowly through a write-heavy execution task
  and then jumps. A peer waiting to become the least-gas worker may
  therefore wait until that task ends where it used to wait for part of it.

`tests/repack` now lays schedules out for the deferring clock and reserves
the deferred gas against each worker's limit itself (next section). Such a
schedule has no spans reserved for deferred gas, so absorption only applies
to whatever idle spans it has for other reasons, where it makes the
executor's admission more lenient than the policy's own accounting. Once no
old-clock schedules need replaying, absorption can be removed and the
executor's accounting for this executor becomes the plain rule above.

### Block building

The packing policies that emit a schedule (`CrossWorkerTunablePolicy` and
`ConflictAwarePolicy`) lay a block out on the clock that the executor will
run it on, and charge deferred gas against each worker's gas limit the way
the executor does. The gas limit itself is the policy's own: the per-worker
gas limit it is configured with, where the executor gives each worker the
whole header gas limit (see [Known Limitations](#known-limitations)).

**Metadata.** The builder's EVM defers `SSTORE` and `LOG` gas as a worker EVM does, so
observing a candidate also measures how much of its gas is deferred:

- `TxMetadata.GasUsed` is unchanged: receipt gas plus worst-case call stipend
  inflation. It is what the transaction counts for against a gas limit: its
  clock gas and deferred gas together.
- `TxMetadata.DeferredGas` is the part of `GasUsed` that is deferred.
- `TxMetadata.ClockGas` is the rest: how far the execution task advances its
  worker's clock. It is never zero: an execution always advances the clock,
  by the intrinsic gas at least, and the policies place execution tasks as
  non-empty intervals. Metadata that claims all of a transaction's gas is
  deferred is read as leaving one gas on the clock.

The capture stream records `DeferredGas`, so offline replays lay blocks out
the same way. Captures made before this change decode with zero deferred gas
and replay as before. Captures made after `SSTORE` gas was deferred but before
`LOG` gas was carry `SSTORE`-only `DeferredGas`; the stream does not record
which opcodes deferred, so they replay with that, and the stranded-gap guard's
default ratio (0.32) assumes more deferral than they contain. Pass
`BackfillDeferredRatio` 0.26 when replaying them, or recapture.

**Placement.** A transaction's gas is split in two for placement: its
*clock gas*, which an execution task takes up on its worker's clock, and its
*deferred gas*. Deferred gas lowers the worker's gas limit when the task that
defers it ends, which is when the executor charges it. So the gas limit that
a task sees is the per-worker gas limit less the deferred gas of the tasks
before it on the worker. A candidate can be placed at a position if:

1. Its transaction gas limit fits below the gas limit it sees:
   `start + tx gas limit <= limit - deferred gas before it`. This mirrors the
   executor's check when an execution starts.
2. Its clock gas fits before the next task on the clock:
   `start + clock gas <= start of the next task`.
3. Every execution task after it still passes rule 1 once the candidate's
   deferred gas has lowered the gas limit for it too.
4. The worker's clock still ends below the gas limit less all of the
   worker's deferred gas, the candidate's included. Rules 1 and 3 do not
   imply this when the last task on the worker is a validation task, or a
   transaction that call stipends make use more than its gas limit.

The clock gas and deferred gas of the transactions executed on one worker
therefore never add up to more than the per-worker gas limit, and a block's
gas never exceeds `workers x limit`. With nothing deferred these are the
rules from before deferral: rules 1 and 2 as they were, rule 4 only as the
task's own end fitting below the gas limit, and rule 3 always holding.
Placements are unchanged.

Each worker's queue keeps its total deferred gas, and each task on it the
deferred gas before it and the highest point that it or a later task needs
the gas limit to stay above. Inserting a task updates them, so the search
for a gap reads the four rules off the queue without adding up its tasks.
Rule 3 only matters to the cross-worker policy, which places tasks into
gaps; `ConflictAwarePolicy` appends to a queue and never has a task after
the candidate.

A transaction whose gas limit exceeds the per-worker limit widens the limit
of the block it is placed in. The tasks already placed in such a block are
held to the widened limit; each new candidate is still placed against its
own.

Validation tasks defer nothing and reserve nothing; they only have to stay
below the worker's limit less the gas deferred on it.

**Stranded gaps.** Rule 3 ties a gap on a worker's clock to what is above
it: a gap can be backfilled only while every execution task above it has room
left for the deferred gas of what goes in. That room is the worker's *slack*:
the gas limit less the highest point that any of its tasks needs the limit to
stay above. A task placed high on a worker with little slack strands the gaps
below it for every transaction that defers gas. Before deferral a gap was
self-contained: what fitted in it could go in.

The rules allow such placements, and deferral invites them. Workers that have
deferred different amounts have different limits left. A transaction that a
dependency holds back to a point high on the clock may no longer fit on the
worker its dependency ran on and still fit on one that has deferred less, far
above that worker's last task and with little slack left above itself. Before
deferral it fitted on no worker and waited for the next block. A chain of
dependent transactions does this link after link, each time on another
worker, and the block seals with much of its workers' clocks idle.

The cross-worker policy therefore declines an execution placement that would
strand too much: the *stranded-gap guard*. For a worker it estimates the
stranded gas as

    idle gas - slack * clock gas / deferred gas    (not below zero)

where the idle gas is the clock gas below the worker's last task that no task
takes up, and `clock gas / deferred gas` is the inverse of
`BackfillDeferredRatio`: how much gas the transactions that would backfill a
gap are taken to defer for each gas they put on the clock. The slack pays for
that much gap. The ratio is configured, 0.32 unless set: the transactions
of mainnet blocks 67,000,001-67,010,000 average 0.26 with only `SSTORE` gas
deferred, and deferring `LOG` gas as well is estimated to raise that to 0.32
(to be recomputed from the next capture). It is a property of the workload
and not read off the block. A placement is declined
if it raises the estimate by more than `StrandedGasTolerance`, 500,000 gas
unless configured. The search then tries the next position up on the same
worker. A candidate left without a placement is deferred to a later block, as
one that fits nowhere is, and the block stays open. With the guard on,
`ExecLazyOpen` also breaks ties among lanes that offer the same start by the
smallest gap the placement opens. `AllowStranding` turns both off.

The slack is the room that rule 3 leaves, not the room at the top of the
worker. Rule 3 holds each task's whole gas limit, and where gas limits are
well above the gas used, as on mainnet, the top of a worker looks free long
after the reservations have closed it. A guard that went by the room at the
top recovered a small part of what this one does on the mainnet range.

The guard does not change which placements are valid; it passes over some of
them. It never declines a block's first transaction: on an empty worker a
placement at the start of the clock opens no gap. It goes by the configured
ratio whether or not the block has deferred anything, so it also declines in
a block that defers nothing, where no gap can in fact be stranded. It is on
for every cross-worker configuration. `ConflictAwarePolicy` appends to its
queues and opens no gaps.

What it buys and what it costs, from offline replays with `cw_lazyopen75` and
20M gas per worker:

| | Guard off | Guard on |
| --- | --- | --- |
| Microbench capture, Zipf 1.0, 8 workers: block fill | 81% | 95% |
| Microbench capture, Zipf 1.5, 8 workers: block fill | 58% | 97% |
| Microbench capture, Zipf 1.5, 16 workers: block fill | 51% | 97% |
| Mainnet blocks 67,000,001-67,010,000, 4 workers: blocks needed | 285 | 268 |
| The same, 8 workers | 151 | 141 |
| The same, 16 workers | 109 | 118 |
| The same, 16 workers: transactions in the first block | 2,368 | 3,157 |

Declining has a cost: a declined transaction waits, and a chain gets fewer of
its links into a block. Where a stream is limited by its chains and not by
gas, as the mainnet range is at 16 workers, blocks are fuller but more of
them are force-emitted at the lookahead boundary to drain what waited. The
tolerance is there because small strandings are not worth that.

**What this buys.** A write-heavy transaction used to occupy its full gas on
a worker's clock. Now it occupies a fraction of that, so more of the block's
work overlaps in time. The gas limit is not relaxed: where the gas limit is
what limits a block, it holds the same transactions as before in far less
clock.
The baseline cross-worker policy, whose scattered validation tasks fragment
the workers' clocks, also fits more transactions, because shorter execution
tasks fragment less.

**Reporting.** `PackedBlock.QueueGasUsed` remains how far the schedule takes
each worker's clock. (For `ConflictAwarePolicy` that is its watermark, one
gas past the worker's last validation task, as before.)
`PackedBlock.QueueDeferredGas` is the gas deferred on each worker, and
padding and free-space figures subtract both. The schedule speedup metric,
per block and in aggregate, compares clock work with the clock makespan;
`BlockMetric.GasLimitSpan` is the most any worker uses of its gas limit, clock
gas and deferred gas together. The tx log has a `deferred_gas` column, added as
its last. The gas-weighted dependency chain metrics still use `GasUsed`, so
they are unchanged and comparable across policies; they no longer correspond
to time on the deferring clock, and the speedup metric can exceed the
gas-weighted parallelism bound (`IBPGas`) that is derived from them.

### Interaction with `AlignSchedulerGasWithExecutionTime`

That knob makes the state-write opcodes advance the clock by a fixed
scheduler-accounting amount (400 for `SSTORE`) and counts nothing else. On an
EVM that defers `SSTORE` gas, deferral takes precedence for `SSTORE`: the
clock advances as described above and the rest of the price is deferred, so
the full price counts against the budget, which the knob alone does not do.
`CREATE`, `CREATE2` and `SELFDESTRUCT` are still accounted for by the knob.
Numbers from the microbench `deterministic-aligned` case are therefore not
comparable across this change.

## Invariants

- For every `SSTORE`, clock advance plus deferred gas equals its price.
- With the alignment knob off, a worker's clock plus its deferred gas is
  what its clock alone would have been without deferral.
- Deferred gas is charged exactly once per execution attempt, to the worker
  that ran the attempt, and is never given back.
- A worker's clock plus its deferred gas, less refunds, never exceeds its
  limit after an admitted execution.
- With deferral off, the interpreter and the admission behave as before.

## Testing

libevm (`core/vm/deferred_sstore_gas.libevm_test.go`): the split for cold,
warm and no-op `SSTORE`s; a warm `SSTORE` right after a cold one; consensus
gas unchanged; reverts, out-of-gas, the reentrancy sentry, static calls and
nested calls; accumulation across runs and `Reset`; other write opcodes
unaffected with the alignment knob on and off; pre-Berlin forks (Istanbul and
Petersburg) splitting at the warm read price. `LOG0`-`LOG4`
(`core/vm/deferred_log_gas.libevm_test.go`): the split across topic counts
and payload sizes, memory already expanded, static calls, out-of-gas, and
`SSTORE`s and `LOG`s in one frame.

Block building (`tests/repack/deferred_gas_test.go`): the gap search's
four rules; a randomized check, over all policy configurations and
with transactions that use their whole gas limit, that every emitted block
respects each worker's gas limit as the executor accounts for it and keeps
dependent transactions in order; exact-fit cases, one gas either side, for
each placement rule; blocks widened by an oversized transaction; the clock
shrinking while the gas used against the gas limit does not; the metrics and the seal probe; the
capture round trip.
The stranded-gap guard (`tests/repack/stranded_gap_test.go`): the estimate,
and that what it predicts for a placement is what the queue shows once the
task is on it; a chain's link declined on the worker it would strand a gap
on, with the tolerance one gas either side and under several ratios; the
guard declining in a block that defers nothing; and, with the guard as strict
as it goes, every configuration still emitting valid blocks and packing every
transaction.
`tests/microbench` checks on real contract transactions that deferred gas is
measured for storage writes and not for reads, that the clock gas a
transaction is placed with is exactly how far a deterministic executor's
worker clock advances when it runs it, and that the schedules replay on the
prebuilt executor without re-execution.

What these do not cover is the executor refusing a block that the policy
considers within its gas limit: every replay runs with a header gas limit
well above the policy's per-worker gas limit, so the executor's own check
never binds there. The policy's accounting is checked against the rules
stated above, not against an executor run at the limit.

Executors (`blockexecutor/deferred_sstore_gas_test.go`,
`blockexecutor/gas_admission_test.go`): admission arithmetic; charging at
the end of an execution, including a failing one, and for a transaction that
defers only `LOG` gas; identical receipts across
all executor types, with deferral only in the deterministic ones; the charge
surviving re-execution; the budget being enforced at the start of an
execution and not rechecked at commit; the shared pool still checking at
commit; and the prebuilt executor's absorption for idle spans that are
exact, longer, shorter and carried over, and after a re-execution.

## Known Limitations

- **Per-worker admission is stricter than the block rule by 21,000 gas.**
  `executeTx` advances the worker's clock by the minimum intrinsic gas
  before it samples the worker's remaining gas, and the transaction's gas
  limit, which includes that intrinsic gas, must then still fit. In the
  example above `deterministic` with one worker now needs 207,220 where
  `sequential` needs 186,218: the 21,000, and 2 gas by which the worker's
  clock is bumped after earlier tasks. This predates this design.
- **Cold is the access-list notion**, as described above. It over-counts a
  slot that is cold for gas but already in the block-wide reader cache, and
  under-counts a slot that a transaction's access list pre-warmed.
- **Only `SSTORE` and `LOG0`-`LOG4` are split.** `CREATE`, `CREATE2` and
  `SELFDESTRUCT` also price later trie work and still advance the clock in
  full.
- **The packing policies do not reserve the execution pre-charge.** Rule 1
  of their placement is the executor's check without the 21,000 gas of the
  limitation above. The executor's per-worker budget is the whole header gas
  limit, which comes from the chain's rules and is far above a worker's share
  of a block, so this does not bind in practice. It also predates this
  design.

- **The stranded-gap guard is an estimate.** It assumes that what backfills
  a gap defers at one configured ratio, whatever the block holds, and it
  counts every gap on a worker against that worker's one slack. A workload
  that defers much more or much less than the ratio assumes needs the ratio
  set for it. The guard works around rule 3's coupling of a gap to the tasks
  above it; it does not remove it.

## TODO

Open items are tracked in
[deferred_sstore_gas_todo.md](deferred_sstore_gas_todo.md): the least-gas
worker no longer being the worker with the most budget, the gas-weighted
parallelism metrics still weighing a dependency chain by all of its gas, and
idle clock not taking up deferred gas.
