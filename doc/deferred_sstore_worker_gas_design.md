# Deferred SSTORE Worker-Gas Accounting Design

## Status

Implemented for the `deterministic` and `deterministic-block-stm` executors.
Implemented on the executor side for `deterministic-prebuilt`; the schedule
producer in `tests/repack` has not been updated yet (see
[Prebuilt-schedule executor](#prebuilt-schedule-executor)).

One problem is known and left open: see
[TODO: the least-gas worker is no longer the worker with the most budget](#todo-the-least-gas-worker-is-no-longer-the-worker-with-the-most-budget).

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

- Changing how any opcode other than `SSTORE` is accounted.
- Changing consensus gas in any way.
- Accounting for trie hashing or commit work on the worker clock.
- Updating the packing policies in `tests/repack`. That is the next step.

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

- `EVM.DeferSStoreGas()` enables it for the EVM's lifetime. It takes no
  amounts: both clock advances are the `SLOAD` prices above.
- `EVM.DeferredTopLevelGas()` returns the cumulative deferred gas. Like
  `TopLevelGasConsumed` it never decreases and survives `Reset`. Unlike it,
  it is only read by the goroutine that owns the EVM, between runs.
- The `SSTORE` gas function already decides whether the slot is cold when it
  prices the opcode. It now also reports that charge on the EVM, the way the
  call gas functions report the gas they forward. The interpreter keeps that
  part on the clock.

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

`executorCore.deferSStoreGas()` enables deferral on every worker EVM. It is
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
Deferral removes the even split (see the TODO below), which is how the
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

Existing schedules are laid out by `tests/repack` with gas that counts
`SSTORE` in full. Such a schedule places the next task on a worker after all
of the gas the previous one consumes, so after an execution the worker
reaches the next start short by at least what the execution deferred.
Fast-forwarding over that gap and also lowering the limit by the deferred
gas would count the same gas twice.

So in this executor only, an idle span that the schedule makes a worker skip
absorbs that worker's outstanding deferred gas: the span is refunded up to
the amount not yet absorbed (`absorbDeferredGas`). For a schedule laid out
with full `SSTORE` gas, a worker's remaining gas at the start of each of its
tasks is then what it was before this change. Deferred gas that no idle span
follows stays charged against the limit.

This keeps existing schedules replayable. It does not make them better:
the schedule's positions still assume the old clock. The intended end state
is that `tests/repack` lays schedules out with the deferring clock and
reserves the deferred gas against each worker's limit itself, at which point
the prebuilt executor's accounting for such schedules is the plain rule
above. Until then two properties of the current state should be kept in mind:

- The equivalence with the old behaviour covers gas admission only, and
  assumes that validations do not re-execute. A re-execution ends at a lower
  clock than before, so its commit becomes visible to tasks the schedule
  placed inside that difference.
- A worker's clock now advances slowly through a write-heavy execution task
  and then jumps. A peer waiting to become the least-gas worker may
  therefore wait until that task ends where it used to wait for part of it.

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
unaffected with the alignment knob on and off.

Executors (`blockexecutor/deferred_sstore_gas_test.go`,
`blockexecutor/gas_admission_test.go`): admission arithmetic; charging at
the end of an execution, including a failing one; identical receipts across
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
  `sequential` needs 186,218. This predates this design.
- **Cold is the access-list notion**, as described above. It over-counts a
  slot that is cold for gas but already in the block-wide reader cache, and
  under-counts a slot that a transaction's access list pre-warmed.
- **Only `SSTORE` is split.** `CREATE`, `CREATE2` and `SELFDESTRUCT` also
  price later trie work and still advance the clock in full.

## TODO: the least-gas worker is no longer the worker with the most budget

The deterministic schedulers give the next transaction to the worker with
the least gas on its clock. While the clock counted all gas, that was also
the worker that had used the least of its budget, and `W` workers each ended
up with about `1/W` of a block's gas.

With deferral the two are different quantities. A write-heavy transaction
barely advances its worker's clock, so that worker is still the least-gas
worker afterwards and takes the next transaction too, while its deferred gas
piles up against its limit. The scheduler keeps choosing the worker with the
least room.

Example: a block of about 2.38M gas, with one transaction that burns about
199k gas of plain computation followed by nine that each do ten cold
`SSTORE`s (about 242k gas each, of which about 42k advances the clock and
200k is deferred). Measured with the `deterministic` executor and two
workers:

| | Worker 0 | Worker 1 |
| --- | --- | --- |
| Clock counts all gas | about 1.17M used | about 1.21M used |
| With deferral | 284k on the clock + 400k deferred = 0.68M used | 297k on the clock + 1.40M deferred = 1.70M used |

The clocks stay level, as the scheduler intends, but worker 1 carries about
71% of the block. The split is more lopsided the less of an `SSTORE`'s price
stays on the clock: with every `SSTORE` advancing the clock by only 100 gas,
cold or not, worker 1 carried about 91% of this block.

Removing the commit-time check dealt with the case this first showed up in,
where nothing was re-executed. What remains:

- Every worker's budget is the whole block gas limit, and a worker's use is
  at most the gas of the transactions before the one it is starting, so
  lopsided load alone does not make a block that fits its limit fail (up to
  the 21,000 gas noted above).
- But the gas of rejected executions stays charged, and it now lands on a
  worker that may have almost no room left. Before, each worker had about
  `(1 - 1/W)` of the limit as slack for that. A nearly full block with
  skewed `SSTORE` load and a re-execution on the loaded worker can therefore
  still fail with "gas limit reached", in `deterministic` when the execution
  starts and in `deterministic-block-stm` when the worker claims it.

Fixing this means the scheduler has to take the budget into account and not
only the clock. One direction, not designed yet: a worker that cannot afford
the next transaction steps aside instead of failing the block, so that
selection is by least clock among the workers that can still afford it, and
the block fails only if none can. A worker's remaining budget depends only
on its own history, so this can stay deterministic. Open points include how
a worker that steps aside in `deterministic` hands off validation of what it
executed without holding the least-gas position, and how the claim and
fast-forward logic of `deterministic-block-stm` treat a worker that can no
longer claim executions.

Left as a TODO.
