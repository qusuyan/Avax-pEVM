# Deferred SSTORE Gas TODO

Open items left by the deferred `SSTORE` gas work. The design is in
[deferred_sstore_worker_gas_design.md](deferred_sstore_worker_gas_design.md).

## 1. The least-gas worker is no longer the worker with the most budget

Status: open. Affects the `deterministic` and `deterministic-block-stm`
executors.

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
  the 21,000 gas noted under Known Limitations in the design doc).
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

A stopgap that needs no scheduler change: give the block header a gas limit
with headroom above what the block's transactions can use. Every worker's
budget is the whole header gas limit, so headroom there is slack for every
worker. It does not fix the lopsided load, and it changes what the header's
limit means for anything else that reads it. Not done.

## 2. Gas-weighted parallelism metrics still weigh a chain by all of its gas

Status: open. Affects reporting in `tests/repack` only; no schedule depends
on it.

The packing policies report, per block, the longest dependency chain
weighted by gas (`PackedBlock.LongestGasChain`), and the tools derive the
inherent parallelism bound from it: `IBPGas = ExecGas / LongestGasChain`.
Both still count all of a transaction's gas (`TxMetadata.GasUsed`).

The achieved speedup of a schedule is now measured on the workers' clocks:
`Speedup = ClockGas / Makespan`. Once gas is deferred the two are in
different units, so `Speedup` is no longer bounded by `IBPGas`, and the gap
between them is no longer scheduling loss. `ibp_explore` prints them side by
side. Example, `cw_baseline` with two workers: two independent transactions
that defer nothing, then a chain of four that each defer 99,900 of their
100,000 gas, gives `IBPGas` 1.5 and `Speedup` 1.996.

The chain metrics were left on full gas so that they stay comparable with
runs made before deferral, and across captures made with and without it.

What to decide:

- Whether the time a chain takes is better modelled by clock gas. If the
  deferred gas is work that still has to happen in sequence somewhere (trie
  updates at commit), neither weight is right for it on its own.
- If so, whether to switch `LongestGasChain` and `IBPGas` to clock gas, or
  to report a second, clock-weighted chain next to them so that old and new
  runs can still be compared.
