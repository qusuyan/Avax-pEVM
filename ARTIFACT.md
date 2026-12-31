# Rota artifact

This tree is avalanchego with the parallel EVM executors and the experiment
tooling behind the Rota paper. Section numbers refer to the paper.

## Build layout

The root `go.mod` replaces two dependencies with sibling checkouts:

    replace github.com/ava-labs/libevm => ../libevm
    replace github.com/ava-labs/firewood-go-ethhash/ffi => ../firewood/ffi

so `../libevm` and `../firewood` must sit next to this directory. The libevm
checkout carries the hooks the executors call (for example
`state.ParallelReader` and `EVM.TopLevelGasConsumed`). `go.work` adds
`graft/coreth`, `graft/evm` and `graft/subnet-evm` to the workspace; run Go
commands from the repository root so the workspace and the replace lines apply.

Build Firewood's FFI library first; cgo links it from `../firewood/target/release`:

    (cd ../firewood && cargo build --release -p firewood-ffi --features ethhash,logger)

Go 1.25.8 works; Go 1.24 does not, since `../firewood/ffi/go.mod` requires
1.25.8. Go 1.27 panics at start-up decoding `genesis/checkpoints.json` unless
`GOEXPERIMENT=nojsonv2` is set (`tests/repack/repack.sh` and
`scripts/reexec_repacked_abl.sh` export it). If blst dies with SIGILL, set
`CGO_CFLAGS="-O2 -D__BLST_PORTABLE__"`, as `scripts/constants.sh` does:

    export GOTOOLCHAIN=go1.25.8 CGO_CFLAGS="-O2 -D__BLST_PORTABLE__"
    go test ./graft/coreth/core/parallel/... ./tests/repack/...

## Executors

The `parallel-execution-type` VM option selects the executor (`FactoryByType`
in `graft/coreth/core/parallel/blockexecutor/executor.go`). Every parallel
configuration in the paper uses the `delta` txn state:

| paper | `parallel-execution-type` |
|---|---|
| OCC | `sequential-validate` |
| RapidLane | `block-stm` |
| Rota-OCC | `deterministic` |
| Rota-BlockSTM | `deterministic-block-stm` |
| Rota-Prebuilt | `deterministic-prebuilt` |

`tests/reexecute/c` names these presets `parallel-<type>-delta` and the
serial baseline `serial`; the scripts prefix the state scheme, as in
`firewood+parallel-deterministic-delta`.

## Experiments

Plotting scripts are in `scripts/analysis/`.

- §6.1 (Synthetic Workload): `tests/microbench/run_repack_e2e_microbench.sh`
  runs `BenchmarkRepackEndToEndMicrobench`;
  `tests/microbench/repack_rounds_sweep_config.md` describes the sweep, the
  CSV columns and the pipeline (`tests/microbench/parse_repack_sweep.py`,
  then `repack_sweep_analysis.py`).
- §6.2 (Production Trace): `tests/repack/repack.sh` repacks C-Chain blocks
  with the `sequential_fill` and `cw_lazyopen75` builders (see
  `tests/repack/README.md`); `scripts/reexec_repacked.sh` replays them under
  serial and the parallel executors. Plots: `repack_ibp_analysis.py` (IBP,
  gas per block), `reexec_repack_analysis.py` (throughput, block processing
  time). The sensitivity-to-user-load figure replays blocks repacked with
  `repack.sh -e maxage` and the filler sweep (`-l`, `-m`; `-t` writes the
  per-transaction log) through `scripts/reexec_repacked_abl.sh`. Plots:
  `reexec_repack_abl_analysis.py`, `repack_ibp_batch_analysis.py`,
  `txlog_deferral_analysis.py`.
- §6.3 (Cost of Determinism): `scripts/reexec_repacked_cw.sh` replays the same
  `cw_lazyopen75` blocks under every executor. Plots:
  `repack_overhead_analysis.py`.

Notes:

- The re-execution scripts call `sudo` to turn off SMT, set the CPU governor
  and drop the page cache, and pin the run to CPUs 0-15 with `taskset`.
- `repack.sh` writes `<policy>-<workers>[-<emission>]-batch-<window>`
  directories (no emission suffix for lookahead, its default), while
  `reexec_repacked.sh` and `reexec_repacked_cw.sh` read `<policy>-<workers>`
  (for example `cw-lazyopen75-16`); rename or link the directories.
- By default `repack.sh` runs one sweep per filler ratio from 0.2 to 2.0;
  `-l ""` runs a single sweep without fillers.
