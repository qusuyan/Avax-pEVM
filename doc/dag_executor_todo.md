# DAG-Scheduled Executor: TODO Draft

Status: draft, nothing implemented.

Goal: the repack builder emits, next to each block, a dependency DAG over the
block's transactions (nodes = final tx index). A new parallel executor takes
that DAG and only hands out an execution task for tx `b` once every tx with an
edge into `b` has finished executing.

## 0. Decisions to settle first

- [ ] **Edge direction / conflict kind.** The request says: edge `a -> b` iff
  `a < b` and *a reads* a field *b writes* (write-after-read). Under the MVCC
  block states we already use, WAR is not a conflict: `a` reads versions
  `< a`, so a later write by `b` is invisible to it. The conflict that forces
  ordering is read-after-write: `b` reads a field `a` writes. **Proposed:**
  edge `a -> b` iff `a < b` and `b` reads a key that `a` writes
  (`WriteSet` or `CommWriteSet`). Confirm, or say if WAR/WAW edges are
  wanted for a non-MVCC state backend.
- [ ] **Full edges vs. last-writer edges.** Under MVCC, `b` reading key `k`
  only needs the *last* non-commutative writer of `k` before `b` (plus every
  commutative balance-delta writer of `k` after that last absolute writer,
  since deltas fold). This is what `very_bad_policy.go`'s `lastWriterDepth`
  already assumes. Last-writer edges keep the DAG near-linear in size while
  giving the same schedule constraints. **Proposed:** emit last-writer edges;
  optionally transitively reduce.
- [ ] **Trust model.** Is the DAG trusted (benchmark-only, skip validation),
  or untrusted (executor must still detect missed edges)? **Proposed:**
  support both via a knob; default to validated, so a wrong DAG costs
  performance, never correctness (fits the paper's "tolerates false/missed
  dependencies" point).
- [ ] **Deterministic or not.** The draft below is a non-deterministic
  (BlockSTM-like) executor. A deterministic variant (gas-time claim gate) can
  come later on top of the same DAG.
- [ ] **Code-change constraint.** For `deterministic-block-stm` the rule was
  "new files only, plus an additive `FactoryByType` case". Same rule here?
- [ ] **Name.** Working name: executor type `"dag"`, `ExecutorTypeDAG`.

## Part 1: Builder emits the DAG (`tests/repack`)

### 1.1 Build the DAG

- [ ] Compute the DAG once per emitted block in the builder, not per policy,
  so every policy (`sequential_fill`, `conflict_aware`, cross-worker, very_bad,
  ...) gets it. Natural hook: `packedBlockBuilder.EmitCurrent`
  (`builder.go`), right after `applyPackedOrder(packed)`, over `packed.Txs`
  in **final block order**.
- [ ] New file `tests/repack/dag.go`:
  - `type BlockDAG struct { Preds [][]uint32 }` (in-edges per tx index;
    `Preds[b]` sorted, all `< b`).
  - `func BuildBlockDAG(txs []PackedTx) *BlockDAG`: one forward pass keeping
    `lastWriter map[string]int` (absolute writes) and
    `deltaWritersSince map[string][]int` (comm-delta writers since the last
    absolute write). For each tx `b`: for each read key, add edges from
    `lastWriter[k]` and from `deltaWritersSince[k]`; then update the maps
    from `b`'s `WriteSet` / `CommWriteSet`. Dedupe preds.
  - Keys come from `Candidate.Metadata.{ReadSet,WriteSet,CommWriteSet}`
    (same `existsAccessKey` / `objectAccessKey` encoding as `executor.go`).
- [ ] **Commit order vs. final order.** Metadata is captured when the
  candidate is committed (`CommitCandidate`, commit order); `applyPackedOrder`
  may then reorder to `packed.Txs`. Verify every policy only reorders in ways
  that keep each RAW producer ahead of its reader (receipts are reused, so
  this should already hold). Add a debug assertion in `BuildBlockDAG`: if a
  reader's metadata was observed with a producer that now sits *after* it,
  fail loudly.
- [ ] Fillers: included like any tx (they are in `packed.Txs` with metadata).
  Confirm filler metadata is populated by the same observe path.
- [ ] Cross-check: longest path in the DAG (unit weights) must equal
  `PackedBlock.LongestChain` for policies that compute it. Add as a test, and
  optionally as a runtime check behind a flag.
- [ ] Optional: transitive reduction (only if edge counts in 1.4 look large).

### 1.2 Encode and store

- [ ] New `tests/reexecute/dag.go` (lives in `tests/reexecute` for the same
  import-cycle reason as `schedule.go`):
  - `DAGKey(height) = "dag/" + bigEndianUint64(height)` (lex-sorts after block
    keys like `sch/`, so existing iterators are unaffected).
  - `EncodeDAG` / `DecodeDAG`: version byte `0x01` + RLP, or a compact varint
    form: per tx, `count` then delta-encoded pred indices. Decide after 1.4.
  - Decode-time checks: `len(Preds) == txCount` (checked at executor parse,
    since the decoder does not know the block), every pred `< b`, sorted,
    no duplicates.
  - The executor-side type should live in `blockexecutor` (e.g.
    `blockexecutor.DAG`) so `tests/reexecute` can decode into it, mirroring
    `blockexecutor.Schedule`.
- [ ] `BlockWriter.WriteBlock` (`blockdb.go`): add the DAG to the same
  `database.Batch` as the block (atomic pair). Either widen the signature to
  `WriteBlock(block, schedule, dag)` or add a `WriteBlockWithDAG` extension
  interface (if the no-modify rule applies). Nil DAG = no key written.
- [ ] `pack` flag `-emit-dag` (default on? off?) and `repack.sh` passthrough.

### 1.3 Reader side

- [ ] `tests/reexecute/db.go`: add `DAGBytes []byte` to `BlockResult`;
  `CreateBlockChanFromLevelDB` does one extra `db.Get(DAGKey(h))`,
  `ErrNotFound` -> nil.

### 1.4 Stats

- [ ] Add per-block `dag_edges` (and max in-degree) to `ibp.csv` and
  `summary.json`, so the storage overhead per tx is visible. Feeds the
  encoding choice in 1.2.

### 1.5 Tests

- [ ] `dag_test.go`: hand-built read/write sets covering RAW, WAR (no edge),
  WAW (no edge under MVCC), last-writer shadowing, delta-writer chains,
  absolute write after deltas, exists/lifecycle keys.
- [ ] Encode/decode round-trip + rejection cases (bad version, forward edge,
  unsorted, duplicate).
- [ ] Builder test: run a small pack with each policy and check
  longest-path == `LongestChain`.
- [ ] Oracle test: re-execute each emitted block sequentially with a
  read/write-set-recording txn state, recompute the DAG from that, and check
  it equals the emitted one (catches commit-order vs. final-order drift).

## Part 2: DAG-scheduled executor (`graft/coreth/core/parallel/blockexecutor`)

### 2.1 Plumbing

- [ ] DAG handoff, mirroring the schedule: `SetCurrentDAG(*DAG)` /
  `takeCurrentDAG()` (atomic pointer swap) in a new `dag_executor.go`.
  Missing DAG -> strict error naming the height (same choice as prebuilt).
- [ ] `ExecutorTypeDAG` + additive `FactoryByType` case.
- [ ] Runtime builder: reuse the BlockSTM block state
  (`statedb_block_stm_block_state.go`: txIndex-keyed MVCC, reads resolve the
  highest writer `< i`, estimate markers). It already has the visibility we
  need; no new block state expected.
- [ ] `vm_reexecute.go`: preset `parallel-dag-delta` (and `-base`); install the
  DAG from `blkResult.DAGBytes` before `e.execute`, like the schedule.
- [ ] `scripts/reexec_repacked.sh`: add the executor case.
- [ ] Analysis scripts (`reexec_repack_analysis.py`,
  `repack_overhead_analysis.py`): register in EXECUTORS / order / labels /
  colors / markers.

### 2.2 Scheduler

- [ ] Parse: check `len(Preds) == txCount`, preds in range and `< b`. Build
  `succs [][]uint32` and `pending []atomic.Int32` (= in-degree).
- [ ] Ready queue: txs with `pending == 0`. Order: lowest tx index first
  (min-heap or per-worker deques with stealing). Later option: builder
  supplies a critical-path priority.
- [ ] Worker loop:
  1. pop ready tx `b` (block until one is ready or the block is done);
  2. execute incarnation against the MVCC state (reads resolve `< b`);
  3. publish writes (as BlockSTM does at execution time);
  4. mark `b` executed; for each `s` in `succs[b]`, decrement `pending[s]`,
     push `s` when it hits 0.
  This is exactly "only assign a task when every incoming edge comes from a
  finished tx".
- [ ] Termination: done when all txs are executed (trusted mode) or all
  validated (validated mode). Count with one atomic; no cursor scanning.

### 2.3 Correctness when the DAG is wrong (validated mode)

- [ ] Missed edge: `b` may read a stale value from a not-yet-executed `a < b`.
  Keep BlockSTM read-set validation: after all of `b`'s preds and all
  `a < b` are executed, validate `b`'s read set; on failure, write estimates,
  re-execute `b`, and re-validate dependents (BlockSTM's existing cascade).
  Simplest scheme: validation in tx order behind a validation cursor, as in
  BlockSTM, run on whichever worker is idle.
- [ ] Reading an estimate marker: abort and register `b` as a dynamic
  dependent of the writer (BlockSTM's dependency path), i.e. a runtime-added
  edge.
- [ ] False edge: only costs parallelism, no handling needed.
- [ ] Trusted mode knob: skip validation entirely (benchmark ceiling;
  must never be used for real blocks). Counter for re-executions so tests can
  assert zero when the DAG is exact.

### 2.4 Finalization

- [ ] Follow BlockSTM: fold MVCC histories at `WriteBack`, build receipts in
  tx order, check block gas at the end, surface `exec.Err` in tx order.
- [ ] Gas admission: none, like BlockSTM (not deterministic, so no per-worker
  budgets). Revisit if a deterministic DAG variant is built.

### 2.5 Tests

- [ ] Unit: scheduler on synthetic DAGs (chain, fan-out, fan-in, diamond,
  empty) checks no tx starts before its preds finish (task-trace hook, like
  `task_trace.go`).
- [ ] Parity: add the executor to
  `TestParallelExecutorsMatchSequentialEndToEnd`
  (`coreth/core/state_processor_test.go`); requires a DAG source there:
  compute it from a sequential pre-run of the same block.
- [ ] Wrong-DAG tests: empty DAG (all independent) and DAG with dropped
  edges still match sequential in validated mode; malformed DAG (forward
  edge, wrong length) is rejected at parse.
- [ ] Exact-DAG test: zero re-executions.
- [ ] End-to-end: pack a small range with `-emit-dag`, reexecute with
  `parallel-dag-delta`, compare state roots with sequential.

### 2.6 Benchmarks

- [ ] Compare against block-stm, deterministic-block-stm and prebuilt on the
  same repacked ranges (1-16 workers): throughput, re-executions, idle /
  spin-wait time, DAG decode + parse overhead.

## Open questions

- Should the builder also ship a per-tx priority (critical-path length) with
  the DAG, or let the executor compute it from the DAG (cheap: one reverse
  pass)?
- For blocks from `sequential_fill` (no conflict awareness), is the DAG still
  useful enough to emit, or only for conflict-aware policies?
- If the DAG is later fed to the deterministic executors, the prebuilt
  schedule and the DAG overlap; keep both or derive one from the other?
