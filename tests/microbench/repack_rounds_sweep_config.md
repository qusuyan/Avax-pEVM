# Microbenchmark sweep (paper §6.1) — experiment configuration

Source: `BenchmarkRepackEndToEndMicrobench` in `tests/microbench/repack_e2e_test.go`
— the single benchmark, which packs each sequence once and replays it under every
executor (see the regex below to narrow). Data file: `repack_zipf_sweep.csv`
(see Pipeline).

## Fixed workload
| parameter | value | notes |
|---|---|---|
| Operation | `rhw` (ReadWrite / `hashSlots`) | SLOAD + KECCAK256×rounds + SSTORE per key |
| NumContracts | 10,000 | deployer EOAs + contracts created in untimed deploy blocks (excluded from all metrics) |
| NumKeys | 1 | 1 storage slot per contract → the contract is the conflict unit, so Zipf controls the conflict rate directly |
| KeysPerTx | 20 | the *mean* of a per-tx geometric distribution of accesses to the single slot (warm after the first) |
| Rounds | 50 | the *mean* of a per-tx geometric distribution of KECCAK rounds |
| TxnStateType | delta | `parallel.TxnStateTypeDelta` |
| StateScheme | firewood | |

## Feeder (steady-state TTL-drop) knobs
| parameter | value | notes |
|---|---|---|
| TargetBlocks | 5 | measured blocks per run (`REPACK_TARGET_BLOCKS` overrides) |
| TTL | 3 | pending lifetime in batches |
| BatchSize | default = `MempoolScale` × `perWorkerTxns` (`MempoolScale` default 12, `defaultMempoolScale`) | overload; `perWorkerTxns` = per-worker gasLimit / `repackTxGasLimit(rhw, 0, 1)` — the *smallest possible* tx: **no state access (0 keys)**, i.e. intrinsic + calldata/dispatch framing only (operation- and round-independent). Using the true floor (not a mean-key tx) makes `perWorkerTxns` an upper bound on txns per lane, so real txns (mean 20 keys, 50 rounds) being ~10–20× heavier means the pool holds far more candidates than a block can fit. Worker-count-independent; `MempoolScale` (or the `REPACK_OVERLOAD` env) sets the factor. |

## Swept axes
- **zipf** ∈ {0.0, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75, 2.0} — contract-selection skew (= conflict rate, given NumKeys=1).
- **packing × executor** — sweep through packing first so we don't pack txns multiple times for evaluation:
  - seqfill × {serial, sequential-validate, block-stm}
  - cwlazyopen (`cw_lazyopen75`) × {deterministic, deterministic-prebuilt, deterministic-block-stm}
- **workers** ∈ {1, 2, 4, 6, 8, 10, 12, 14, 16} (`repackWorkerCounts`) — number of workers for the parallel executors; serial runs once per (zipf, packing), on the single-lane (w1) packing.
- Only cells with workers ∈ {8, 16} or zipf ∈ {0, 1, 1.5} run (a filter in the benchmark loop), so serial runs only at zipf ∈ {0, 1, 1.5}.
- `REPACK_ZIPF`, `REPACK_PACKINGS`, `REPACK_WORKERS` and `REPACK_SEED` narrow the sweep or fix the seed; `REPACK_KEYS_PER_TX`, `REPACK_HASH_ROUNDS` and `REPACK_OPERATION` change the workload.

## Columns

Identity (from the sub-benchmark name `zipf_{z}/{packing}/{executor}[/w{w}]`):
`zipf, packing, executor, workers`

Every other column is a `b.ReportMetric` value emitted by `runRepackExecution` (one
row per cell). Grouped by what coreth reports:

**Throughput / headline**
- `txnsPerSecExec` — measured txns ÷ `execTime` (execution-engine throughput; execTime, not wall, per project focus on tx execution).
- `MgasPerSecExec` — measured gas ÷ `execTime`, in Mgas/s.
- `ns/op`, `allocs/op`, `B/op` — Go's built-in timing + the `b.ReportAllocs()` heap counters (memory-resource proxy).

**Hardware-resource utilization** — coreth's own per-block numbers (`graft/coreth/core/blockchain.go`, sampled via gopsutil), enabled by pointing `CORETH_PER_BLOCK_TIMING_LOG_FILE` at a per-cell file and averaged over the benchmark blocks. Absent in any CSV produced before this was wired in.
- `cpuUtilPct` — coreth's `cpu_utilization_percent` (process CPU percent; **100% ≈ one core**, so parallel executors exceed 100%).
- `diskReadMBs` / `diskWriteMBs` — coreth's `cache_disk_read/write_bytes_per_second` ÷ 1e6 (device-level, gopsutil). Aggregated read+write by the analysis script.
- `diskReadIOPS` / `diskWriteIOPS` — coreth's `cache_disk_read/write_iops` (device-level). Aggregated read+write by the analysis script. ~0 here: in-memory chain DB + page-cached Firewood means no device I/O during execution.

**Stage times (whole-run, summed across workers; `…Ms`)**
- `execTimeMs`, `validationTimeMs`, `commitTimeMs` — execution / validation / commit.
- `reexecutionTimeMs` — aggregate re-execution time.
- `firstExecFinishMs` — time at which all txns finished their first speculative execution.

**Per-txn stage latencies (mean over all benchmark txns; `…Ms`)**
- `firstExecTimeMs`, `readSetValidationTimeMs`, `writeSetCommitTimeMs`, `parallelReaderTimeMs`.

**Re-execution**
- `reexec` — total re-executions; `reexecdTxns` — distinct txns that re-executed.
- `reexecdFirstExecMs` / `reexecdLastReexecMs` — mean first-exec / last-(committed)-reexec latency of re-executed txns.

**Gas ratios (mean; how much of a txn's gas each stage charged)**
- `firstExecutionGasRatio`, `readSetValidationGasRatio`, `writeSetCommitGasRatio`, `reexecutionGasRatio`.

**Packing properties (constant across executors sharing a packing)**
- `ibpAvg`, `ibpAgg`, `maxDepChain` — intra-block parallelism (tx count / longest RAW chain) and the longest chain.
- `ibpGasAvg`/`ibpGasAgg`, `ibpTimeAvg`/`ibpTimeAgg` — IBP with the longest chain weighted by consumed gas (block gas / max-gas chain) and by per-tx execution time (block exec time / max-time chain). The three maximizing chains differ; the gas/time variants expose whether the parallelizable txns are the cheap ones. Per-tx exec time is the executor-independent isolated execution recorded at pack time (`TxMetadata.ExecNanos`).
- `blocks`, `txsPerBlock`, `blockGasUtilPct` — emitted-block counts and gas fill vs the per-block budget.
- `txnsFed`, `txnsDropped`, `dropRatePct` — TTL-drop feeder diagnostics.

## Run conditions
- `-benchtime 1x` (single iteration per cell — directional; expect a few % noise).
- Runs executed solo (no concurrent benchmarks) so execTime/throughput is uncontended.
- Each (zipf, packing, worker count) is packed **once** and replayed under every applicable executor, so `ibp*`/`blockGasUtil*`/`drop*` are shared across the executors of a packing.
- Filter regex (full sweep): `BenchmarkRepackEndToEndMicrobench/`. Narrow by appending `zipf_1.00/`, a packing (`seqfill`/`cwlazyopen`), an executor, or `/w8$`.

## Pipeline
1. Run: `go test ./tests/microbench/ -run '^$' -bench BenchmarkRepackEndToEndMicrobench/ -benchtime 1x -timeout 21600s > repack_zipf_sweep.raw.txt` (`tests/microbench/run_repack_e2e_microbench.sh` wraps the same `go test -bench` call but passes no `-timeout`, so Go's 10-minute default applies)
2. CSV: `python3 tests/microbench/parse_repack_sweep.py repack_zipf_sweep.raw.txt repack_zipf_sweep.csv`
3. Plots: `python3 scripts/analysis/repack_sweep_analysis.py` → one plot per sweep × comparison set × metric (one comparison set; hardware-metric plots auto-skip until the CSV carries the `cpu*`/`disk*` columns). Add `--dry-run` to print the series without matplotlib.
