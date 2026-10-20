# Informed Executor: TODO Draft

Status: implemented (Part 1 and Part 2, 2026-10-19/20), reviewed to closure.
Kept as the record of decisions and of how to run the benchmarks. Not done:
a LevelDB round-trip test (`pack -emit-dag` → `vm_reexecute.go`) and the
benchmark numbers themselves.

Goal: the repack builder emits, next to each block, a dependency DAG over the
block's transactions (nodes = final tx index). A new parallel executor, the
**informed executor** (`ExecutorTypeInformed = "informed"`), takes that DAG
and only hands out an execution task for tx `b` once every tx with an edge
into `b` has finished executing. The name stresses that it needs the full
dependency information up front; it does nothing useful without it.

## 0. Settled decisions (2026-10-19)

1. **Edge kind: RAW.** Edge `a -> b` only if `a < b` and `b` reads a key
   that `a` writes (`WriteSet` or `CommWriteSet`); item 2 says which of
   those writers. WAR and WAW are not conflicts under the MVCC block state
   (reads resolve to versions `< b`), so they get no edge.
2. **Last-writer edges** (revised 2026-10-20, replacing "full edges"). For
   each key `b` reads: an edge from the last absolute writer before `b` plus
   every delta writer after it. Under index-resolved MVCC a reader only
   needs those finished; full edges made the executor wait on older writers
   it never reads from, lengthening the critical path (the DAG path exceeded
   `LongestChain` exactly in those cases).
3. **No trust model.** Research-level performance testing only: the executor
   assumes the DAG is exact and does no read-set validation or re-execution.
   Correctness is checked externally (state root / receipt root on insertion,
   parity tests), not at runtime.
4. **Non-deterministic.** BlockSTM-like (txIndex-keyed MVCC, publish at
   execution time, fold at WriteBack). No gas-time claim gate, no per-worker
   budgets.
5. **Same code layout as before.** New files only, each executor in its own
   file; the only edit to shared code is the additive `FactoryByType` case
   (plus the equally additive wiring in reexecute/scripts). New builder
   methods go on `DefaultRuntimeBuilder` from a sibling file, reached through
   an extension-interface type-assert, so `RuntimeBuilder` is not widened.
6. **Name.** `InformedExecutor`, type string `"informed"`, DAG type
   `blockexecutor.DependencyDAG`.
7. **DAG production is opt-in.** Gated behind `pack -emit-dag` (default
   off). A run without the flag behaves exactly as today.

## Part 1: Builder emits the DAG (`tests/repack`)

### 1.1 Build the DAG

- [x] **Opt-in only.** DAG production is off by default and enabled per run
  by a builder option (`TxnBatchBuilder.SetEmitDependencyDAG(true)` /
  `ReplayOptions.EmitDependencyDAG`, surfaced as `pack -emit-dag`). With the
  option off, nothing in this part runs: no DAG is built, no `dag/` key is
  written, no stats columns are added, and every existing output is
  byte-identical to today. Every check-box below is understood as "when
  enabled".
- [x] Compute the DAG once per emitted block in the builder, not per policy,
  so every policy (`sequential_fill`, `conflict_aware`, cross-worker, very_bad,
  ...) gets one. Hook: `packedBlockBuilder.EmitCurrent` (`builder.go`), right
  after `applyPackedOrder(packed)`, over `packed.Txs` in **final block
  order**, guarded by the option.
- [x] New file `tests/repack/dag.go`:
  - `func BuildDependencyDAG(txs []PackedTx) *blockexecutor.DependencyDAG`.
  - One forward pass keeping `writers map[string][]uint32`: per key, the
    last absolute writer so far followed by the delta writers after it. For
    tx `b`: for each read key `k`, add every entry of `writers[k]` to
    `Preds[b]`; then reset `writers[k]` to `{b}` for each key in `WriteSet`
    and append `b` for each key in `CommWriteSet` not also in `WriteSet`.
    Dedupe and sort `Preds[b]`.
  - Keys come from `Candidate.Metadata.{ReadSet,WriteSet,CommWriteSet}`
    (same `existsAccessKey` / `objectAccessKey` strings as `executor.go`).
- [x] **Commit order vs. final order.** Metadata is captured when the
  candidate is committed (`CommitCandidate`, commit order); the final order
  is the policy's (`SortByValidatePosition` for cross_worker /
  conflict_aware; inclusion = commit order for sequential_fill / very_bad,
  whose `Txs` is appended per included push and never sorted). The DAG is
  only valid if every RAW writer still precedes its reader there, which each
  policy's placement rule guarantees (reader's validation after every prior
  writer's). No runtime check is built in: from the access sets alone a
  writer at a higher final index is indistinguishable from a legitimate
  write-after-read, so the check would false-positive; it would need the
  read *versions*, which `accessSetFromReadSet` discards. Precondition
  documented on `BuildDependencyDAG`; the oracle test below is the check.
  Possible follow-up if ever needed: keep the read version per key in
  `TxMetadata`, map `Sequence -> final index`, fail when a read version's
  writer sits later (that would let the precondition be checked; it would
  not replace the edge rule, since a balance read's version names only the
  highest contributing entry, not the other folded deltas).
- [x] Fillers: included like any tx (they are in `packed.Txs` with metadata
  from the same observe path). Confirm.
- [x] Cross-check: the DAG's longest path is reported next to
  `PackedBlock.LongestChain` (`dag_longest_path` vs `longest_chain`). Both
  follow the last-writer rule, so they are equal for cross-worker; for
  `sequential_fill`/`very_bad`, whose chains ignore delta writers (a
  pre-existing imprecision of their IBP), the DAG path is never smaller and
  exceeds the chain only when a read's deltas since the last absolute write
  sit deeper than that writer. Pinned by
  `TestBuildDependencyDAGLongestPathMatchesSequentialFill` (equal, no
  deltas, incl. an older deeper writer) and
  `TestSummaryBuilderDependencyDAGMetrics` (delta case, path 2 vs chain 1).
  No runtime assertion.

### 1.2 Encode and store

- [x] `blockexecutor.DependencyDAG` type (new file
  `blockexecutor/dependency_dag.go`):
  `type DependencyDAG struct { Preds [][]uint32 }`, `Preds[b]` sorted, all
  `< b`. Plus `Validate() error` (structure only: range, sorted, no dups;
  used by the decoder, which does not know the block) and
  `ValidateForBlock(txCount int) error` (structure plus node count; used by
  the block writer and the executor).
- [x] New `tests/reexecute/dag.go` (same package as `schedule.go`, for the same
  import-cycle reason):
  - `DAGKey(height) = "dag/" + bigEndianUint64(height)` (lex-sorts after block
    keys like `sch/`, so existing iterators are unaffected).
  - `EncodeDAG` / `DecodeDAG`: version byte `0x01` + RLP of `[][]uint32`.
    Switch to delta-varint packing only if 1.4 shows the RLP form is too
    big.
- [x] `BlockWriter` (`blockdb.go`): add the DAG to the same `database.Batch`
  as the block and schedule (atomic triple). Widen `WriteBlock(block,
  schedule, dag)`; nil DAG (the default, option off) writes no key. (Only
  two callers: `builder.go` and tests.)
- [x] `pack` flag `-emit-dag` (**default off**; a run that will not be
  replayed under the informed executor pays nothing) and a `repack.sh`
  passthrough (e.g. `-g/--emit-dag`). `summary.json` records whether the
  flag was on so a replay that finds no `dag/` keys can point at the cause.

### 1.3 Reader side

- [x] `tests/reexecute/db.go`: add `DAGBytes []byte` to `BlockResult`;
  `CreateBlockChanFromLevelDB` does one extra `db.Get(DAGKey(h))`,
  `ErrNotFound` -> nil.

### 1.4 Stats

- [x] Per-block `dag_edges`, `dag_max_in_degree`, `dag_longest_path` in
  `ibp.csv` and a `dependency_dag` object in `summary.json` (`blocks`,
  `total_edges`, `average_edges_per_tx`, `max_in_degree`,
  `total_longest_path`, `max_longest_path`), so the size of the DAG is
  visible. Decides whether item 2 in §0 gets revisited. Columns are
  appended last and only present when `-emit-dag` is on, so existing
  analysis scripts (which read by column name) are unaffected. Names are
  documented in `tests/repack/README.md`, "Dependency DAG".

### 1.5 Tests

- [x] `dag_test.go`: hand-built read/write sets covering RAW (edge), WAR (no
  edge), WAW (no edge), several absolute writers (only the last gets an
  edge), deltas after the last absolute writer (all get edges), a key in
  both write sets counted once, read-your-own-write/delta, dedupe across
  keys, sort order. No reader-before-writer detection (see 1.1).
- [x] Encode/decode round-trip + rejection cases (bad version, forward edge,
  unsorted, duplicate, wrong length at `Validate`).
- [x] Builder tests: DAG off by default, built and reported on
  `EmittedBlock` when on, handed to a `DependencyDAGAssembler` and stored by
  `LevelDBBlockWriter` next to the block (`TestTxnBatchBuilder*DependencyDAG*`,
  `TestLevelDBBlockWriterStoresDependencyDAG`). Longest path ==
  `LongestChain` without delta writes, pinned for `sequential_fill`
  (`TestBuildDependencyDAGLongestPathMatchesSequentialFill`); the delta gap
  for `sequential_fill`/`very_bad` pinned by
  `TestSummaryBuilderDependencyDAGMetrics` (chain 1 vs path 2). A pack
  through every real policy is part of the oracle test below.
- [x] Default-off test: same pack without the flag writes no `dag/` key and
  produces `ibp.csv` / `summary.json` identical to the pre-change output.
- [x] Oracle test (`tests/microbench/repack_dependency_dag_test.go`,
  `TestRepackEmittedDependencyDAGsMatchOracle`): a conflict-heavy pack
  through `sequential_fill`, `cross_worker`, `cross_worker_foldwaw`,
  `cw_lazyopen75` and `very_bad` (the microbench's policies; `conflict_aware`
  is not wired there), a DAG for every emitted block, longest path ==
  `LongestChain` for the cross-worker policies (>= for the others); then
  re-execute each emitted block sequentially with a read/write-set-recording
  txn state, recompute the DAG from that, compare with the emitted one
  (catches commit-order vs. final-order drift and anything the builder's
  set-to-key conversion, `accessSetFromReadSet` / `accessSetsFromWriteSet`,
  drops; it shares `DeltaTxnState`'s recording and `BuildDependencyDAG` with
  the builder, so bugs there are covered by `dag_test.go` and the informed
  replay's root check, not by this equality).

## Part 2: Informed executor (`graft/coreth/core/parallel/blockexecutor`)

### 2.1 Plumbing

- [x] DAG handoff, mirroring the schedule: `SetCurrentDependencyDAG(*DependencyDAG)`
  / `takeCurrentDependencyDAG()` (atomic pointer swap) in
  `blockexecutor/informed_executor.go`. Missing DAG -> strict error naming
  the block (same choice as prebuilt).
- [x] Files: `informed_executor.go` (executor + handoff),
  `informed_scheduler.go` (ready queue / in-degree bookkeeping),
  `informed_factory.go`, tests alongside. `ExecutorTypeInformed` constant +
  one additive `FactoryByType` case in `executor.go`.
- [x] Block state: reuse `statedb_block_stm_block_state.go` as-is (txIndex-
  keyed MVCC, reads resolve the highest published writer `< b`). With an
  exact DAG and no re-execution, no estimate markers are ever written, so
  the estimate/abort paths are simply never taken. Runtime builder method
  `BuildInformedBlockState` on `DefaultRuntimeBuilder` from a new sibling
  file in `parallel/` (same pattern as
  `blockexecutor_runtime_deterministic_block_stm.go`), if the existing
  BlockSTM builder method cannot be reused directly.
- [x] `vm_reexecute.go`: preset `parallel-informed-delta` only (the DAG is
  recorded with `DeltaTxnState`; under `BaseTxnState` balance credits are
  read-modify-writes the DAG does not order; assumed, not checked); install the
  DAG from `blkResult.DAGBytes` before `e.execute`, like the schedule.
- [x] `scripts/reexec_repacked.sh`: add the executor case.
- [x] Analysis scripts (`reexec_repack_analysis.py`,
  `repack_overhead_analysis.py`): register in EXECUTORS / order / labels /
  colors / markers (label e.g. "Informed").

### 2.2 Scheduler

- [x] Parse: `dag.ValidateForBlock(txCount)`. Build `succs [][]uint32` and
  `pending []atomic.Int32` (= in-degree).
- [x] Ready queue: a buffered channel of capacity `txCount` (each tx is
  sent exactly once, so sends never block); `finish` sends the released
  successors and the finish that completes the block closes it so idle
  workers exit; stop/cancel are `select` cases, no spinning. Order among
  ready txs is release order: with an exact DAG no two ready txs conflict,
  so it is immaterial (user decision 2026-10-20, replacing the mutex +
  min-heap). Later option: priority by critical-path length.
- [x] Worker loop:
  1. receive a ready tx `b` (blocks while none is ready and the block is
     not done);
  2. execute `b` once against the MVCC state (snapshot = reads `< b`);
  3. publish writes (as BlockSTM does at execution time);
  4. mark `b` executed; for each `s` in `succs[b]`, decrement `pending[s]`,
     push `s` when it hits 0; bump the done counter.
  This is exactly "only assign a task when every incoming edge comes from a
  finished tx".
- [x] Termination: done when the executed counter reaches `txCount`. No
  cursors, no validation phase.
- [x] Errors: a tx execution error is stored per tx and surfaced in tx order
  at finalization (BlockSTM convention); other workers drain and stop.

### 2.3 Finalization

- [x] Follow BlockSTM: fold MVCC histories at `WriteBack`, build receipts in
  tx order, check block gas at the end, surface `exec.Err` in tx order.
- [x] Gas admission: none (shared pool only for the block limit check), like
  BlockSTM.
- [x] Correctness backstop is external: insertion already validates state and
  receipt roots against the serial headers, so an inexact DAG shows up as a
  root mismatch, not as silent divergence. Expose a counter of
  "ready-queue stalls" (worker found nothing ready) for the benchmark.

### 2.4 Tests

- [x] Unit: scheduler on synthetic DAGs (chain, fan-out, fan-in, diamond,
  empty, dense diamond) with a task-trace hook (like `task_trace.go`)
  asserting no tx starts before all its preds finish, and that every tx runs
  exactly once.
- [x] Parity: add `"informed"` to `TestParallelExecutorsMatchSequentialEndToEnd`
  (`coreth/core/state_processor_test.go`). Needs a DAG source there: compute
  it from a sequential pre-run of the block with a read/write-set-recording
  txn state (reuse the oracle helper from 1.5).
- [x] Malformed DAG (forward edge, wrong length, missing DAG) rejected at
  parse with a clear error.
- [x] End-to-end (in-process): the oracle test above replays the packed
  blocks under the informed executor with the emitted DAGs and InsertChain
  checks the roots against the serial headers. Not covered: the LevelDB
  round trip through `pack -emit-dag` + `vm_reexecute.go`.

### 2.5 Benchmarks

- [x] Microbench: `informed` added to `repackParallelExecutors` on every
  packing it can run on (sequential_fill, cross_worker_foldwaw,
  cw_lazyopen75, very_bad); `newRepackE2ESetup` always emits DAGs
  (`Setup.DependencyDAGs`, `Setup.LongestChains`) and `insertRepackBlocks`
  installs them per block (deploy blocks get the chain DAG).
- [x] Benchmark utilities cover `informed` end to end, microbench and
  real-trace alike (see "Running the end-to-end benchmarks" below):
  `tests/microbench/run_repack_e2e_microbench.sh` + `parse_repack_sweep.py`
  + `scripts/analysis/repack_sweep_analysis.py` (registered as
  `informed`/"Informed", drawn from the seqfill packing in both sets), and
  `tests/repack/repack.sh -g` + `scripts/reexec_repacked.sh` +
  `scripts/analysis/reexec_repack_analysis.py` /
  `repack_overhead_analysis.py`. Numbers not yet collected.

## Running the end-to-end benchmarks

Two pipelines exist; both already include the informed executor.

**Synthetic microbench** (one machine, minutes): packs a generated stream
through `sequential_fill`, `cw_lazyopen75` and `cross_worker_foldwaw` and
replays each packing under every executor registered for it in
`repackParallelExecutors` (`tests/microbench/repack_e2e_test.go`), `informed`
on all three (it is also registered for `very_bad`, which the sweep does not
pack). Every setup emits DAGs, so no flag is needed.

```sh
cd tests/microbench
REPACK_TARGET_BLOCKS=5 REPACK_WORKERS="1,4,8,16" REPACK_ZIPF="0,1,1.5" \
  BENCH_PATH='^BenchmarkRepackEndToEndMicrobench$' BENCHTIME=1x COUNT=3 \
  ./run_repack_e2e_microbench.sh | tee raw.txt
python3 parse_repack_sweep.py raw.txt sweep.csv
python3 ../../scripts/analysis/repack_sweep_analysis.py --csv sweep.csv --outdir plots
```

Other knobs (`os.Getenv` in `repack_e2e_test.go`): `REPACK_PACKINGS`
(comma-separated, like `REPACK_WORKERS` and `REPACK_ZIPF`; can only narrow the
three packings above), `REPACK_KEYS_PER_TX`, `REPACK_HASH_ROUNDS`,
`REPACK_OPERATION`, `REPACK_OVERLOAD`, `REPACK_SEED`, `IBP_CSV_DIR`. Cell
names are `zipf_<s>/<packing>/<executor>/w<N>` and `go test` matches
`-bench` slash by slash, so only the informed cells is
`BENCH_PATH='^BenchmarkRepackEndToEndMicrobench$/.*/.*/^informed$'` (setups
are still built for every packing).

**Real-trace macrobench** (C-Chain blocks, hours): three steps.

1. Repack the source blocks once per policy and worker count, with DAG
   emission on (`-g`). Each run writes a LevelDB holding blocks, schedules
   and `dag/<height>` entries, plus `summary.json` and `ibp.csv` (with the
   `dag_*` columns), under
   `<output>/<policy-with-dashes>-<workers>[-<emission>]-batch-<batch>/`
   (`block_subdir` in `repack.sh`; `-l ""` skips the default filler sweep,
   which would nest everything under `filler-<control>-<p>/`).

   ```sh
   ./tests/repack/repack.sh -g -l "" -b <source-block-dir> -s <state-snapshot> \
     -c "sequential_fill cw_lazyopen75" -w "1 2 4 8 16" -x 1000 -y <end-block> \
     -o output/repack/
   ```

   `reexec_repacked.sh` expects the plain names `sequential-fill-<workers>`
   and `cw-lazyopen75-<workers>`, so link or rename the `-batch-<batch>`
   directories to those (e.g. `ln -s sequential-fill-4-batch-1000
   sequential-fill-4`) and copy or link each `ibp.csv` to
   `<ibp-dir>/<layout>-<workers>-ibp.csv` for step 3. A block directory
   packed without `-g` has no DAGs and the informed replay fails at the
   first block with "no dependency DAG installed".

2. Replay under every executor. `firewood+parallel-informed-delta` is in
   `TEST_CONFIGS`; `block_subdir_for_config` points it at
   `sequential-fill-<workers>`, the same blocks `block-stm` replays. Each
   (config, workers) run writes `<output>/<config>-<workers>.csv` (per-block
   timing log) and the serial baseline `<output>/firewood+serial.csv`.

   ```sh
   ./scripts/reexec_repacked.sh -b output/repack/ -s <state-snapshot> \
     -x <start-block> -y <end-block> -w "1 2 4 8 16" \
     -c "firewood+parallel-block-stm-delta firewood+parallel-informed-delta" \
     -o output/performance/
   ```

   The script pins CPUs, drops caches and disables SMT, so it wants sudo.

3. Analyse. `reexec_repack_analysis.py` parses the per-config CSVs by file
   name (`PARALLEL_FILE_RE`, which knows `informed`) and joins each run to
   its packing's `ibp.csv` (`ibp_layout_for_stem`: informed →
   `sequential-fill-<workers>-ibp.csv`). `repack_overhead_analysis.py`
   matches `firewood+parallel-<executor>-delta-<workers>.csv` generically,
   uses `--ibp-dir` only together with `--voluntary-only`, and then joins
   every executor, informed included, to `cw-lazyopen75-<workers>-ibp.csv`,
   so the link step in step 1 must cover both layouts' `ibp.csv` files.

   ```sh
   python3 scripts/analysis/reexec_repack_analysis.py output/performance/ \
     --pattern '*.csv' --ibp-dir <ibp-dir> \
     --output-dir output/performance/plots --print-table
   python3 scripts/analysis/repack_overhead_analysis.py \
     --datadir output/performance/ --ibp-dir <ibp-dir>
   ```

   `repack_overhead_analysis.py` also draws the worker-time breakdown;
   `informed` is in `BREAKDOWN_EXECUTORS`, where its `TotalSpinWaitTime` is
   the blocking wait on the ready channel.

## Open questions

- Should the builder also ship a per-tx priority (critical-path length) with
  the DAG, or let the executor compute it (one reverse pass)?
- DAG size on hot-key workloads: with last-writer edges a storage slot costs
  one edge per reader; only balances read after many deltas (one edge per
  delta since the last absolute write) can fan in widely. Wait for the 1.4
  numbers.
- The DAG and the prebuilt schedule both come from the builder; once the DAG
  exists, is a DAG-informed deterministic variant worth more than the
  prebuilt one? Out of scope for now.
