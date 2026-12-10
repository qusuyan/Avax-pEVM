# Deterministic Scheduler Wrapper — Design

## Status

Implemented. Executors built on the wrapper:

- `wrapped-deterministic` (OCC);
- `wrapped-deterministic-block-stm` (BlockSTM);
- `wrapped-deterministic-eager`, the OCC executor with an opt-in extension
  that lets a validation start without the claim gate.

Their schedules were checked task by task against the existing
`deterministic` and `deterministic-block-stm` executors, and their performance
was compared on the repack microbenchmark (results below). The hand-written
executors are unchanged.

## Goal

The paper (§5.4, §5.5) presents the deterministic scheduler as a wrapper
around the scheduler of any optimistic parallel executor. The two existing
deterministic executors were written by hand, each with the determinism
machinery woven into its own scheduler. This change factors that machinery
into one generic wrapper, `detWrapper` in
`graft/coreth/core/parallel/blockexecutor/deterministic_wrapper.go`, and
instantiates it with the schedulers of `sequential-validate` (OCC) and
`block-stm` (BlockSTM). The instantiations must reproduce the existing
executors' schedules exactly, so that the comparison measures only the cost
of the generic structure.

## The wrapper

Per worker, the loop of paper Listing 1:

```go
for {
    if !isLeastGasTime(w) { continue }               // claim gate
    log.Materialize(scheduler, gasTime[w])           // visible notifications, in order
    task, stop := scheduler.NextTask()
    if stop { return }
    if task != nil {
        busy[w] = true
        handle(task)
        log.Append(task, gasTime[w], w)              // task-finish notification
        gasTime[w] += bump                            // end-of-task bump
        busy[w] = false
    } else if g, ok := log.MinPendingGasTime(); ok && allBusyWorkersPast(g) {
        gasTime[w] = g + 1                           // skip ahead
    }
}
```

The wrapper owns:

- **The claim gate**: only the worker earliest in `(gas, workerID)` among
  workers that have not exited may claim. Claims are therefore serialized, in
  increasing position order. `claimMu` is taken with `TryLock` and panics on
  contention, as in `deterministic-block-stm`: contention would mean the gate
  is broken.
- **The notification log**: a lock-free multi-producer stack (one CAS per
  push) plus a min-heap private to the claimer, ordered by
  `(gas, workerID, seq)`. A finished task never touches scheduler state; it
  returns its notification, which the wrapper pushes stamped with the worker's
  gas. The next claimer pops the visible prefix and feeds it to the base
  scheduler in order. Claim positions never decrease, so each notification is
  materialized exactly once and never undone.
- **Busy/idle and exited flags**, with the store order publications →
  notification → bump → idle flag, idle strictly last.
- **Skip-ahead and termination**, including the freeze-then-reconfirm rule of
  `deterministic-block-stm`: a jump or a done/stuck decision is acted on only
  when a second claim under the held condition sees the same thing.

The base executor plugs in through `detWrapBase`:

| Method        | Side  | Purpose                                                    |
|---------------|-------|------------------------------------------------------------|
| `materialize` | claim | apply one notification to the scheduler state              |
| `nextTask`    | claim | claim a task (or none, or a deterministic failure)         |
| `enabling`    | claim | can this pending notification make a task claimable?       |
| `drained`     | claim | no task can ever become available again                    |
| `runTask`     | task  | handle a task; return its notification                     |

Claim-side methods are only ever called by the worker that passed the gate,
so the base scheduler's state needs no synchronization at all.

### Configuration knobs, and why they exist

The two existing executors were designed independently and differ in three
details. Reproducing their schedules exactly requires the wrapper to support
both, so these are configuration, not policy:

1. **Visibility** of notifications to a claimer at `(p, w)`.
   *Gas-strict* (paper, `deterministic-block-stm`): stamps with gas `< p`.
   *Position-inclusive* (`deterministic`): stamps `(gas, worker) <= (p, w)`.
   Positions are unique per worker and the gate guarantees every position
   below the claimer's has finished publishing, so including the claimer's own
   position is sound; it lets a worker see its own notification without a
   bump.
2. **End-of-task bump.** BlockSTM bumps +1 after every task (paper). The OCC
   executor bumps only at commit, inside `commitTx`, and not after
   executions. Changing either would shift every later gas position.
3. **Idle policy.** BlockSTM skips ahead; OCC exits (paper §5.5): execution
   tasks are always available, and a task makes at most one validation task
   available, which the finishing worker claims next, so a worker that finds
   nothing can leave the gate.

One refinement over the paper's listing: skip-ahead targets the earliest
pending notification that can **enable** a task (`enabling`), not the
earliest pending notification. For BlockSTM, a blocked execution's
notification enables nothing unless the publication it waits for has already
materialized; otherwise that publication's own notification wakes it.
Jumping to it anyway only moves the clock. This is what
`deterministic-block-stm` does (it skips only to rewind stamps), and dropping
the refinement changes its skip-ahead rows (checked by mutation, below).

## OCC instantiation (`wrapped-deterministic`)

`wrapped_deterministic_occ.go`. The base scheduler is `sequential-validate`'s:
an execution cursor, validation of the next transaction to commit once it has
executed, validation before execution. Notifications: *executed(i)* and
*committed(i)*. The task bodies are `DeterministicExecutor`'s, with the slot
publication replaced by the returned notification; the store is the same MVCC
block state, versions are derived from worker gas the same way, and
admission is per-worker.

**Why the schedule matches.** Transaction i's validation becomes available
once both *executed(i)* and *committed(i−1)* are visible. The worker that
logged the later of the two (in position order) is the first claimer that can
see both: every earlier claim is below that position, and every later claim
waits for that worker to claim first. Since validation has priority, it takes
the task. That is exactly the rule the hand-written executor implements
directly ("whichever of the two completions is later validates").

**Where it differs: wall-clock time.** The hand-written executor lets that
worker start the validation without passing the gate. That is sound for OCC
specifically, because a validation reads only the committed state of earlier
transactions, which sequential commit makes final. The wrapper, as in the
paper, gates every claim. Validations are OCC's sequential critical path, so
gate waits on them translate directly into block latency. See Results.

**Eager follow-ups (`wrapped-deterministic-eager`).** This is an opt-in
extension of the paper's wrapper. A base executor may implement
`detWrapEagerBase.eagerTask`, which a worker polls, without `claimMu`, while
it waits at the gate. If the base hands back a task, the worker starts it
without passing the gate. That is sound only when (1) a gated claim would
give this worker the same task, and (2) the task's inputs are already final
whatever other workers are doing.

The OCC base implements it with the hand-written executor's continuation
rule. Each execution and commit publishes its completion position before
logging its notification. After executing i, a worker takes validation i
once i−1 has committed at or before its position. After committing i, it
takes validation i+1 if i+1 finished executing at or before its position.
A per-transaction CAS (`valTaken`) keeps a gated claim from handing out a
validation that was started eagerly. Only the worker the rule picks can ever
reach that CAS first: nobody can claim past its position until it has taken
the task. The schedule is unchanged (checked by the same equivalence test).

## BlockSTM instantiation (`wrapped-deterministic-block-stm`)

`wrapped_deterministic_block_stm.go`. The base scheduler keeps BlockSTM's two
cursors and its per-transaction status/incarnation machine. Follow-up tasks go
through two pending queues instead of being run by the finishing worker
(paper §5.5). Notifications:

- *published(t, inc, didNotWriteNewKeys)*: t becomes Executed; validate t
  (point) or t and its successors (sweep); wake registered dependents.
- *blocked(t, inc, blocker, claimGas)*: t's execution read an estimate. If
  the blocker's first publication at or above `claimGas` has already
  materialized, t is woken at once; otherwise t registers as a dependent.
- *aborted(t, inc)*: t becomes re-executable; its successors revalidate past
  the estimates.

Compared with `deterministic-block-stm`, all scheduler state is now
claim-side, so it needs no stamps and no "effective status as of p"
interpretation. Status transitions are applied in gas order as notifications
materialize, which yields the same view. The dependency handshake (publish
log plus registration under the blocker's mutex) also moves claim-side. In
gas order, the wake stamp `max(firstPublish >= claimGas, endGas)` is simply
the stamp of whichever of the two notifications materializes second.

The single piece of shared task-side state is `abortedThrough`, a per-tx CAS
that lets only the first of two failing validations of the same incarnation
append estimates. Both are claimed at the same gas, the second only after the
first has finished, and both would append identical entries at identical
gas. The losing validation logs nothing, as before (`stale`).

The policy details are `deterministic-block-stm`'s, so that the schedules
match:

- validate only below the execution cursor;
- point versus sweep validation after a publication;
- re-executions before fresh executions;
- per-worker admission with TxGas headroom at claim.

Relative to the non-deterministic `block-stm`, this means the validation
cursor scans forward from 0 bounded by the execution cursor (instead of
starting at the end and being lowered), and wakes are queued (instead of
lowering the execution cursor).

## Verification

- `wrapped_deterministic_equivalence_test.go`: seven synthetic workloads
  (hot slot, gas ties everywhere, sparse and dense key-value conflicts,
  balance deltas, failed receipts, fewer transactions than workers) at 1, 2,
  3, 4 and 8 workers. The wrapped executor runs under three wall-clock
  perturbations (random sleeps in a third of the executions), and each run
  must match the unperturbed hand-written executor's task trace row for row.
  A row is worker, kind, tx, incarnation, claim gas, end gas, outcome flag,
  plus read/write summaries; skip-ahead rows are included. The runs must also
  match on final state root, receipts and per-tx re-execution counts, and the
  hand-written executor must match the sequential executor. The reference
  runs cover 507 aborts, 753 blocked executions and 875 skip-aheads
  (BlockSTM), and 705 re-executing validations (OCC). Passes under `-race`.
- The same test runs `wrapped-deterministic-eager` against `deterministic`.
- `TestWrappedExecutorsMatchOnWorkerBudgetExhaustion`: with per-worker budgets
  from too small to ample, each wrapped executor aborts exactly when its
  hand-written counterpart does, with the same error kind, and otherwise
  matches it. Only the decision is compared: when several workers run out at
  once, every executor reports whichever error was stored first.
- Mutation check: each of these changes makes the test fail —
  - OCC with gas-strict visibility;
  - OCC with execution before validation;
  - BlockSTM skipping ahead to every pending notification (the paper's
    literal rule);
  - BlockSTM always sweeping after a publication.
- `deterministic_wrapper_test.go`: log ordering under interleaved pushes and
  drains, both visibility rules, and the enabling-filtered skip-ahead target.
- `TestParallelExecutorsMatchSequentialEndToEnd` (core): both executors
  through the production `Process` path on real EVM blocks, validated
  against serially built headers.
- Real EVM, repacked microbench blocks (`cw_lazyopen75`, seed 42, 5 measured
  blocks plus 334 deploy blocks): with `CORETH_PARALLEL_TASK_TRACE_FILE` set,
  the per-block task traces of the wrapped and hand-written executors are
  identical. Wall-clock columns were dropped and all others compared, 311,348
  rows in all:

  | Cell        | OCC rows (V:abort) | BlockSTM rows (V:abort / E:blocked / F:ff) |
  |-------------|--------------------|--------------------------------------------|
  | zipf 1.5 w8 | 36,245 (4,637)     | 57,548 (2,262 / 2,118 / 1,355)             |
  | zipf 0 w16  | 41,253 (411)       | 119,322 (148 / 177 / 1,490)                |
  | zipf 1.0 w4 | 26,137 (529)       | 30,843 (242 / 109 / 725)                   |

## Results

**Setup.** `TestWrappedDeterministicPerf` (tests/microbench) runs
BenchmarkRepackEndToEndMicrobench's workload:

- read-hash-write over 10k contracts, one key each;
- keys/tx and hash rounds geometric with means 20 and 50;
- DeltaTxnState, Firewood;
- `cw_lazyopen75` per-worker packing with a 20M per-worker budget, seed 42,
  5 measured blocks.

Each (Zipf, workers) cell is packed once. The blocks are then replayed under
all four executors for 5 rounds, rotating the executor order every round.
Execution time is coreth's `execTime` for the 5 blocks. The ratio is the
median over rounds of the per-round ratio wrapped / hand-written; the range
in brackets is its min–max. Hardware: 2 × Xeon Silver 4114 (40 threads),
idle otherwise. Re-execution counts are identical within each pair in every
cell, as the identical schedules require.

| zipf | w  | txs    | reexec (OCC / BSTM) | `deterministic` ms | `wrapped-deterministic` ms | ratio               | `deterministic-block-stm` ms | `wrapped-…-block-stm` ms | ratio               |
|------|----|--------|---------------------|-------------------:|---------------------------:|---------------------|-----------------------------:|-------------------------:|---------------------|
| 0    | 4  | 2,551  | 23 / 19             | 2,877              | 2,756                      | 0.969 [0.946,1.034] | 2,904                        | 2,859                    | 0.984 [0.944,1.018] |
| 0    | 8  | 5,062  | 98 / 66             | 2,479              | 2,530                      | 1.015 [0.981,1.034] | 2,541                        | 2,592                    | 1.019 [0.979,1.039] |
| 0    | 16 | 10,421 | 382 / 254           | 2,604              | 2,639                      | 1.018 [0.998,1.050] | 2,840                        | 2,796                    | 1.001 [0.979,1.017] |
| 1.0  | 4  | 2,804  | 523 / 272           | 3,136              | 3,219                      | 1.027 [0.996,1.071] | 3,226                        | 3,160                    | 0.980 [0.924,1.123] |
| 1.0  | 8  | 5,589  | 2,401 / 1,201       | 4,739              | 5,664                      | 1.195 [1.178,1.213] | 2,990                        | 3,020                    | 1.000 [0.954,1.055] |
| 1.0  | 16 | 11,266 | 6,105 / 3,722       | 10,905             | 11,763                     | 1.076 [1.075,1.088] | 3,858                        | 3,902                    | 1.012 [1.005,1.024] |
| 1.5  | 4  | 3,003  | 2,210 / 1,313       | 4,485              | 5,782                      | 1.289 [1.285,1.292] | 4,186                        | 4,154                    | 1.000 [0.967,1.013] |
| 1.5  | 8  | 5,804  | 4,623 / 3,102       | 8,123              | 9,317                      | 1.142 [1.128,1.150] | 3,716                        | 3,673                    | 0.989 [0.954,0.997] |
| 1.5  | 16 | 11,835 | 9,855 / 7,080       | 16,816             | 17,880                     | 1.063 [1.057,1.069] | 4,290                        | 4,362                    | 1.022 [0.997,1.028] |

**BlockSTM: parity.** The wrapped executor is within ±2.2% of the
hand-written one in every cell, inside run-to-run noise. Both gate every
claim, so they wait at the gate equally; the generic log (one heap
operation per notification, in order) costs no more than the hand-written
rewind logs and stamped slots.

**OCC: parity without contention, up to 29% slower with it.** The cause is
the one difference in wall-clock behavior: the gate on validations. On the
traced z1.5 w8 run, the summed gate wait before validation tasks was 32 ms
for `deterministic` and 690 ms for `wrapped-deterministic`. Execution tasks
waited the same (4.5 s each). Validations form OCC's sequential commit
chain, so every wait there delays the whole block. The more validations
re-execute (Zipf), the longer a gated validation holds up the chain. With
more workers the gap shrinks relative to OCC's own (growing) re-execution
cost.

**Eager follow-ups close the OCC gap.** A second, independent run measured
`deterministic`, `wrapped-deterministic` and `wrapped-deterministic-eager` on
the contended cells (same packings, 5 interleaved rounds). The gated ratios
reproduce the first run within 2%. With eager follow-ups the wrapped
executor matches the hand-written one, so gating the validations accounts
for the entire gap and the rest of the generic wrapper costs nothing
measurable.

| zipf | w  | `deterministic` ms | gated ratio         | eager ms | eager ratio         |
|------|----|-------------------:|---------------------|---------:|---------------------|
| 1.0  | 4  | 3,243              | 1.022 [0.956,1.124] | 3,259    | 1.009 [0.933,1.031] |
| 1.0  | 8  | 4,772              | 1.190 [1.183,1.223] | 4,785    | 1.010 [0.973,1.016] |
| 1.0  | 16 | 10,886             | 1.078 [1.071,1.092] | 10,918   | 1.003 [0.988,1.013] |
| 1.5  | 4  | 4,513              | 1.269 [1.229,1.378] | 4,336    | 0.976 [0.961,1.021] |
| 1.5  | 8  | 8,118              | 1.126 [1.125,1.145] | 8,164    | 1.003 [0.993,1.017] |
| 1.5  | 16 | 16,863             | 1.059 [1.055,1.070] | 16,893   | 1.004 [0.999,1.010] |

**What this means for the paper.** The `deterministic` executor (the one the
repack benchmark and its analysis scripts run as the OCC-based deterministic
executor) does not follow Listing 1 for validations: the
worker that makes a validation task available starts it without passing the
claim gate. The schedule is the same either way. Implemented as Listing 1
describes it, \sysocc runs up to 27–29% slower on contended blocks. To keep
the evaluated numbers and the description aligned, §5.5 could state the
rule: in OCC, a validation's assignment (the later of the two enabling
completions) and its inputs (the committed state of earlier transactions)
are both fixed once it becomes available, so the worker that made it
available may start it at once.

## Reproducing

```sh
# schedule equivalence (unit)
go test ./graft/coreth/core/parallel/blockexecutor -run 'TestWrappedDeterministic|TestDetWrap' -race

# performance: four executors on shared packings, interleaved rounds
cd tests/microbench
WRAPPED_PERF=1 WRAPPED_PERF_ZIPF=0,1.0,1.5 WRAPPED_PERF_WORKERS=4,8,16 \
WRAPPED_PERF_ROUNDS=5 WRAPPED_PERF_CSV=/path/wrapped_perf.csv \
  go test -run TestWrappedDeterministicPerf -v -timeout 6h .

# the main repack benchmark with the wrapped executors added
REPACK_WRAPPED=1 go test -run '^$' -bench BenchmarkRepackEndToEndMicrobench ...
```
