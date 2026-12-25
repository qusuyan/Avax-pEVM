#!/usr/bin/env python3

"""Macrobenchmark analysis for repacked blocks (paper §5.3).

For every (executor, worker-count) configuration in the repacked-block dataset
this script derives and emits:

  * Per-block latency and throughput summaries (CSV + CDF plots, both
    per-executor panels and a cross-executor overlay at max workers).
  * Aggregate throughput and speedup vs. worker-count line plots, with serial
    drawn as a horizontal reference (Figure 8 in the paper). Throughput is
    reported both in transactions/s and, when the IBP metadata (--ibp-dir)
    supplies each repacked block's ``total_gas``, in gas/s.
  * Reexecution statistics: mean per-block reexecution count vs. worker-count
    line plot, CDF of the per-block reexecution count, and CDF of the ratio
    (reexecution_time / reexecution_first_execution_time) which quantifies the
    §4 claim that reexecution is faster than first execution because the
    read-version sampling step is skipped.
  * Packing characterization table: per worker-count, per engine mean txns,
    latency percentiles, aggregate tps, and speedup over serial.
  * Resource overhead table: per (executor, workers), the mean
    CPU-utilization, disk IOPS, and disk bandwidth.

Some inputs (notably the sequential-validate runs at 4 and 6 workers) are
truncated relative to the rest of the dataset; we still process them and just
note the row count in any aggregated output.
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.colors as mcolors
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
import matplotlib.ticker as ticker

# Figure style aligned with scripts/analysis/repack_overhead_analysis.py so the
# macrobench figures match the overhead figures (compact, frameless legend, thin
# ticks). Output is saved at SAVE_DPI.
SAVE_DPI = 300
plt.rcParams["font.size"] = "8"
plt.rcParams["lines.markersize"] = 4
plt.rcParams["lines.linewidth"] = 1.2
plt.rcParams["xtick.major.size"] = 2
plt.rcParams["ytick.major.size"] = 2
plt.rcParams["xtick.major.width"] = 0.6
plt.rcParams["ytick.major.width"] = 0.6
plt.rcParams["xtick.major.pad"] = 2
plt.rcParams["ytick.major.pad"] = 2
plt.rcParams["legend.frameon"] = False
plt.rcParams["legend.handlelength"] = 1.4
plt.rcParams["legend.handletextpad"] = 0.5
plt.rcParams["legend.labelspacing"] = 0.2
plt.rcParams["legend.columnspacing"] = 1.5
plt.rcParams['axes.spines.top'] = False
plt.rcParams['axes.spines.right'] = False

# Columns we rely on for latency/throughput derivation. The reexecution and
# resource-utilization plots/tables ask for additional columns; we read those
# opportunistically (missing columns are tolerated by leaving NaN).
LATENCY_COLUMNS = [
    "block_number",
    "txns",
    "exec_time_ns",
    "validation_time_ns",
    "commit_time_ns",
]
OPTIONAL_COLUMNS = [
    "reexecutes",
    "first_execution_time_ns",
    "reexecution_time_ns",
    "reexecution_first_execution_time_ns",
    "cpu_utilization_percent",
    "cache_disk_read_iops",
    "cache_disk_write_iops",
    "cache_disk_read_bytes_per_second",
    "cache_disk_write_bytes_per_second",
]

# Recognized executors, longest/most-specific names first so the regex alternation
# prefers them (e.g. "deterministic-prebuilt" before "deterministic"). This tuple is
# ONLY for parsing; plotting/legend order is EXECUTOR_ORDER below.
EXECUTORS = (
    "sequential-validate",
    "deterministic-prebuilt",
    "deterministic-block-stm",
    "deterministic",
    "block-stm",
    "informed",
)
# Canonical plotting/legend order for the parallel engines, matching EXECUTOR_ORDER in
# repack_sweep_analysis.py and EXECUTORS in repack_overhead_analysis.py so an executor
# appears in the same position across every production-trace figure: OCC, RapidLane,
# Deterministic, Deterministic (Prebuilt), then Deterministic (Shared Gas) and
# Deterministic (RapidLane), which have no sweep counterpart and are appended to the
# deterministic group. serial is drawn separately as a reference, so it is not
# listed here.
EXECUTOR_ORDER = (
    "sequential-validate",
    "block-stm",
    "informed",
    "deterministic",
    "deterministic-block-stm",
    "deterministic-prebuilt",
)
PARALLEL_FILE_RE = re.compile(
    r".*\+parallel-(?P<executor>"
    + "|".join(re.escape(name) for name in EXECUTORS)
    + r")-(?P<txn_state>base|delta)-(?P<workers>\d+)$"
)

# Legend display names per executor. Kept in sync with EXECUTOR_LABELS in
# repack_sweep_analysis.py so an executor reads the same across both the
# synthetic-microbench and production-trace figures. sequential-validate is
# optimistic-concurrency-control validation, shown as "OCC".
EXECUTOR_LABELS = {
    "serial": "Serial",
    "sequential-validate": "OCC",
    "block-stm": "RapidLane",
    "deterministic": "Rota-OCC",
    "deterministic-block-stm": "Rota-BlockSTM",
    "deterministic-prebuilt": "Rota-Prebuilt",
    "informed": "Informed",
}
# Per-executor colors and markers. Each executor renders in ONE fixed
# (color, marker) in every figure it appears in, matching executor_style() in
# microbench_analysis.py so an executor reads the same across the synthetic
# microbench and the production-trace figures. serial is (#444444, "o") exactly
# as in microbench; the parallel engines draw their color from microbench's
# COLOR_CYCLE and their marker from microbench's MARKERS in list order
# ("o","s","^","D","v","P"). Also kept in sync with EXECUTOR_STYLE in
# repack_sweep_analysis.py and EXECUTOR_MARKER in repack_overhead_analysis.py.
EXECUTOR_COLORS = {
    "serial": "#444444",
    "sequential-validate": "#1f77b4",
    "block-stm": "#2ca02c",
    "deterministic": "#ff7f0e",
    "deterministic-prebuilt": "#d62728",
    "deterministic-block-stm": "#9467bd",
    "informed": "#8c564b",
}
EXECUTOR_MARKERS = {
    "serial": "o",
    "sequential-validate": "s",
    "block-stm": "^",
    "deterministic": "D",
    "deterministic-prebuilt": "v",
    "deterministic-block-stm": "X",
    "informed": "P",
}
def worker_shades(base_color: str, workers: list[int]) -> dict[int, tuple]:
    """Map each worker count to a shade of ``base_color``: the lowest count renders
    as a light tint and the highest count as EXACTLY ``base_color``. Used by the
    per-executor CDF panels so every curve in a panel keeps the executor's hue
    (all-OCC-blue, all-Deterministic-orange, ...) while worker counts stay
    distinguishable -- and the max-workers curve matches the executor's canonical
    color in every other figure (which draw each executor at its max worker
    count, e.g. the cross-executor CDF overlays)."""
    base = np.array(mcolors.to_rgb(base_color))
    white = np.ones(3)
    light = white + (base - white) * 0.35  # 35% of the way from white to base
    ordered = sorted(workers)
    n = len(ordered)
    return {
        w: tuple(light + (base - light) * (i / (n - 1) if n > 1 else 1.0))
        for i, w in enumerate(ordered)
    }


# Color cycle used to distinguish worker counts inside a per-executor panel.
WORKER_COLOR_CYCLE = [
    "#1f77b4",
    "#ff7f0e",
    "#2ca02c",
    "#d62728",
    "#9467bd",
    "#8c564b",
]

DEFAULT_WARMUP_ROWS = 100

# Quantile of per-block latency plotted as "the tail" by fig_tail_latency_vs_workers.
TAIL_QUANTILE = 0.999

# Blocks are repacked in 1000-block batches; when a batch runs out of
# transactions the final block of the batch is small. For deterministic-prebuilt
# these tail blocks skew the per-block latency/throughput aggregates, so we drop
# any deterministic-prebuilt block with fewer than this many transactions. Other
# executors are left untouched.
PREBUILT_MIN_TXNS = 0

# Engines reported in the §5.3 packing-characterization table.
PACKING_ENGINES = (
    "deterministic-prebuilt",
    "sequential-validate",
    "block-stm",
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "directory",
        type=Path,
        nargs="?",
        default=Path("data/repacked"),
        help="Directory containing repacked benchmark CSV files (default: %(default)s).",
    )
    parser.add_argument(
        "--pattern",
        default="*.csv",
        help="Glob pattern for selecting files inside the directory (default: %(default)s).",
    )
    parser.add_argument(
        "--warmup-rows",
        type=int,
        default=DEFAULT_WARMUP_ROWS,
        help="Initial rows skipped from each file as warmup (default: %(default)s).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Directory to write the summary CSV and distribution plots (default: %(default)s).",
    )
    parser.add_argument(
        "--print-table",
        action="store_true",
        help="Print the per-configuration summary table to stdout.",
    )
    parser.add_argument(
        "--format",
        choices=["pdf", "png", "pgf"],
        default="pdf",
        help="Output image format (default: %(default)s).",
    )
    parser.add_argument(
        "--ibp-dir",
        type=Path,
        default=None,
        help="Directory containing the IBP (in-block-parallelism) metadata CSVs. "
        "Supplies each repacked block's `total_gas` (for the gas/s throughput "
        "figure) and, under --voluntary-only, its `forced` flag; runs whose IBP "
        "file has no `forced` column are treated as all-voluntary, with a note. "
        "If the directory or a run's IBP file is missing, the gas/s figure is "
        "skipped (an error only under --voluntary-only) "
        "(default: <directory>/../ibp).",
    )
    parser.add_argument(
        "--voluntary-only",
        action="store_true",
        help="Also emit a second plot set (in a voluntary/ subdir) restricted to "
        "blocks the packer emitted voluntarily -- i.e. forced=0 in the "
        "corresponding IBP metadata file. Blocks forced out at a batch boundary "
        "(forced=1) are excluded. Only blocks from IBP files without a `forced` "
        "column are treated as all voluntarily emitted.",
    )
    args = parser.parse_args()
    if args.output_dir is None:
        args.output_dir = args.directory / "analysis"
    if args.ibp_dir is None:
        args.ibp_dir = args.directory.parent / "ibp"
    if args.format == "pgf":
        matplotlib.use("pgf")
        matplotlib.rcParams.update({
            "pgf.texsystem": "pdflatex",    # Use pdflatex, xelatex, or lualatex
            "font.family": "serif",         # Match document font family
            "text.usetex": True,            # Process text/math via LaTeX
            "pgf.rcfonts": False,           # Prevent Matplotlib from forcing its own fonts
        })
    return args


def parse_metadata(file_stem: str) -> dict[str, object]:
    """Map a file stem to (executor, txn_state, workers).

    The serial baseline has no parallel suffix; treat it as a single-worker
    'serial' executor so it slots alongside the parallel configurations.
    """
    if file_stem.endswith("+serial"):
        return {"executor": "serial", "txn_state": "serial", "workers": 1}

    match = PARALLEL_FILE_RE.match(file_stem)
    if match is None:
        return {"executor": file_stem, "txn_state": "unknown", "workers": 0}
    return {
        "executor": match.group("executor"),
        "txn_state": match.group("txn_state"),
        "workers": int(match.group("workers")),
    }


# IBP (in-block-parallelism) metadata join. reexec_repacked.sh's
# block_subdir_for_config decides which repacked-block layout -- and therefore
# which IBP metadata file -- each config replays: deterministic,
# deterministic-prebuilt, and deterministic-block-stm replay the cross-worker
# layout; every other config,
# including serial, replays sequential-fill. We mirror that mapping here so a
# benchmark run can be joined, row-for-row, to the IBP file whose `forced`
# column records whether each repacked block was emitted voluntarily (forced=0)
# or cut under duress (forced=1, e.g. the packer ran out of transactions at a
# batch boundary). Every run is joined to its layout's IBP file; only when that
# file carries no `forced` column (older sequential-fill IBP files don't
# instrument forced emission) are the run's blocks all treated as voluntarily
# emitted, with a note.
def ibp_layout_for_stem(file_stem: str) -> str:
    """'cross-worker' or 'sequential-fill' -- the repacked-block layout the given
    run replayed, matching block_subdir_for_config in reexec_repacked.sh."""
    if (
        "deterministic-prebuilt" in file_stem
        or "deterministic-delta" in file_stem
        or "deterministic-block-stm" in file_stem
    ):
        return "cw-lazyopen75"
    return "sequential-fill"


def ibp_path_for(file_stem: str, workers: int, ibp_dir: Path) -> Path:
    """Path to the IBP metadata CSV for a run. Serial replays sequential-fill-1."""
    if file_stem.endswith("+serial"):
        return ibp_dir / "sequential-fill-1-ibp.csv"
    return ibp_dir / f"{ibp_layout_for_stem(file_stem)}-{workers}-ibp.csv"


def load_ibp_metadata(path: Path) -> pd.DataFrame:
    """The per-block `total_gas` and (if present) `forced` columns of an IBP
    metadata file, one row per block in block_index order (blocks are logged
    one-per-row in execution order, from 0), so row position == block_index."""
    meta = pd.read_csv(
        path, usecols=lambda c: c in {"block_index", "forced", "total_gas"}
    )
    if "block_index" in meta.columns:
        meta = meta.sort_values("block_index")
    return meta.reset_index(drop=True)


def read_benchmark(
    path: Path,
    warmup_rows: int,
    ibp_dir: Path | None = None,
    require_ibp: bool = False,
) -> pd.DataFrame:
    wanted = set(LATENCY_COLUMNS) | set(OPTIONAL_COLUMNS)
    frame = pd.read_csv(path, usecols=lambda c: c in wanted)
    missing = sorted(set(LATENCY_COLUMNS) - set(frame.columns))
    if missing:
        raise ValueError(f"{path} is missing expected columns: {', '.join(missing)}")
    if len(frame) <= warmup_rows:
        raise ValueError(
            f"{path} has {len(frame)} rows, not enough after skipping {warmup_rows} warmup rows"
        )

    # Ensure optional columns exist (NaN if absent) so downstream code can
    # depend on the column being present.
    for col in OPTIONAL_COLUMNS:
        if col not in frame.columns:
            frame[col] = np.nan

    # Row position within the raw file == the IBP block_index (one row per
    # repacked block, execution order, from 0). Captured before the warmup slice
    # so it still aligns with the IBP metadata afterwards.
    frame["ibp_block_index"] = np.arange(len(frame))

    frame = frame.iloc[warmup_rows:].reset_index(drop=True)

    metadata = parse_metadata(path.stem)
    frame["file"] = path.stem
    frame["executor"] = metadata["executor"]
    frame["txn_state"] = metadata["txn_state"]
    frame["workers"] = metadata["workers"]

    # Join the IBP metadata by block_index: `total_gas` (each repacked block's
    # gas, for gas/s throughput) and the `forced` flag so blocks can be split
    # into voluntarily-emitted (forced=0) vs forced-out (forced=1). The join is
    # attempted whenever an IBP directory is supplied; a missing IBP file is an
    # error only when `require_ibp` (i.e. under --voluntary-only), otherwise the
    # gas column is left NaN (and the gas/s figure skipped) with a note.
    frame["gas"] = np.nan
    frame["forced"] = np.nan
    frame["voluntary"] = np.nan
    ibp_path = (
        None if ibp_dir is None
        else ibp_path_for(path.stem, int(metadata["workers"]), ibp_dir)
    )
    if ibp_path is not None and not ibp_path.is_file():
        if require_ibp:
            raise FileNotFoundError(
                f"IBP metadata for {path.name} not found at {ibp_path}; "
                "needed to resolve voluntarily-emitted blocks"
            )
        print(
            f"Note: IBP metadata for {path.name} not found at {ibp_path}; "
            "per-block gas (gas/s throughput) unavailable for this run."
        )
        ibp_path = None
    if ibp_path is not None:
        meta = load_ibp_metadata(ibp_path)
        idx = frame["ibp_block_index"].to_numpy()
        if idx.max(initial=-1) >= len(meta):
            raise ValueError(
                f"{path.name} has block_index up to {int(idx.max())} but "
                f"{ibp_path.name} only has {len(meta)} rows"
            )
        if "total_gas" in meta.columns:
            frame["gas"] = meta["total_gas"].to_numpy(dtype="float64")[idx]
        else:
            print(
                f"Note: {ibp_path.name} has no 'total_gas' column; per-block "
                f"gas (gas/s throughput) unavailable for {path.name}."
            )
        if "forced" not in meta.columns:
            # No `forced` column (older sequential-fill IBP files don't
            # instrument forced emission): treat every block as voluntary.
            print(
                f"Note: {ibp_path.name} has no 'forced' column; treating all "
                f"{path.name} blocks as voluntarily emitted."
            )
            frame["forced"] = 0.0
            frame["voluntary"] = True
        else:
            frame["forced"] = meta["forced"].to_numpy(dtype="float64")[idx]
            frame["voluntary"] = frame["forced"] == 0

    # Per-block latency (ns) and throughput (transactions per second, and gas
    # per second where the IBP join supplied the block's gas).
    frame["block_latency_ns"] = (
        frame["exec_time_ns"] + frame["validation_time_ns"] + frame["commit_time_ns"]
    )
    frame["block_latency_ms"] = frame["block_latency_ns"] / 1_000_000
    latency_s = frame["block_latency_ns"] / 1_000_000_000
    frame["throughput_tps"] = frame["txns"] / latency_s.where(latency_s > 0)
    frame["throughput_gps"] = frame["gas"] / latency_s.where(latency_s > 0)

    # Reexecution ratio: only defined where there was at least one
    # reexecution (else reexecution_first_execution_time_ns is 0 and would
    # NaN-divide).
    re_first = frame["reexecution_first_execution_time_ns"]
    re_time = frame["reexecution_time_ns"]
    valid = re_first > 0
    frame["reexecution_time_ratio"] = np.where(
        valid, re_time / re_first.where(valid), np.nan
    )
    return frame


def load_benchmarks(
    files: list[Path],
    warmup_rows: int,
    ibp_dir: Path | None = None,
    require_ibp: bool = False,
) -> pd.DataFrame:
    frames = [read_benchmark(path, warmup_rows, ibp_dir, require_ibp) for path in files]
    all_runs = pd.concat(frames, ignore_index=True)

    # Drop the small tail blocks left at each 1000-block batch boundary for
    # deterministic-prebuilt (see PREBUILT_MIN_TXNS). Report how many were
    # removed so the reader knows the prebuilt aggregates exclude them.
    is_prebuilt = all_runs["executor"] == "deterministic-prebuilt"
    too_small = is_prebuilt & (all_runs["txns"] < PREBUILT_MIN_TXNS)
    dropped = int(too_small.sum())
    if dropped:
        print(
            f"Note: dropped {dropped} deterministic-prebuilt block(s) with "
            f"< {PREBUILT_MIN_TXNS} txns (batch-boundary tail blocks)."
        )
        all_runs = all_runs.loc[~too_small].reset_index(drop=True)
    return all_runs


def config_order(all_runs: pd.DataFrame) -> list[tuple[str, int]]:
    """Canonical (executor, workers) ordering for stable plotting/legends."""
    present = all_runs[["executor", "workers"]].drop_duplicates()
    pairs = [tuple(row) for row in present.itertuples(index=False, name=None)]
    return sorted(
        pairs,
        key=lambda p: (
            EXECUTOR_ORDER.index(p[0]) if p[0] in EXECUTOR_ORDER else len(EXECUTOR_ORDER) + (0 if p[0] == "serial" else 1),
            p[1],
        ),
    )


def config_label(executor: str, workers: int) -> str:
    name = EXECUTOR_LABELS.get(executor, executor)
    return name if executor == "serial" else f"{name} ({workers}w)"


def build_summary(all_runs: pd.DataFrame) -> pd.DataFrame:
    def pct(column: str, q: float):
        return (column, lambda s, q=q: s.quantile(q))

    summary = (
        all_runs.groupby(["executor", "workers", "txn_state", "file"], as_index=False)
        .agg(
            blocks=("block_number", "size"),
            txns_total=("txns", "sum"),
            latency_ms_mean=("block_latency_ms", "mean"),
            latency_ms_p50=pct("block_latency_ms", 0.50),
            latency_ms_p95=pct("block_latency_ms", 0.95),
            latency_ms_p99=pct("block_latency_ms", 0.99),
            tps_mean=("throughput_tps", "mean"),
            tps_p50=pct("throughput_tps", 0.50),
            tps_p95=pct("throughput_tps", 0.95),
            tps_p99=pct("throughput_tps", 0.99),
        )
    )
    # Aggregate throughput: total txns / total latency over the run (weights by
    # block size, unlike the mean of per-block tps).
    total_latency_s = (
        all_runs.groupby(["executor", "workers", "txn_state", "file"])["block_latency_ns"].sum()
        / 1_000_000_000
    )
    summary = summary.merge(
        (all_runs.groupby(["executor", "workers", "txn_state", "file"])["txns"].sum() / total_latency_s)
        .rename("tps_aggregate")
        .reset_index(),
        on=["executor", "workers", "txn_state", "file"],
    )
    # Same in gas/s (NaN for runs without IBP gas metadata).
    summary = summary.merge(
        (all_runs.groupby(["executor", "workers", "txn_state", "file"])["gas"].sum(min_count=1) / total_latency_s)
        .rename("gps_aggregate")
        .reset_index(),
        on=["executor", "workers", "txn_state", "file"],
    )

    ordering = {pair: i for i, pair in enumerate(config_order(all_runs))}
    summary["_order"] = summary.apply(lambda r: ordering.get((r["executor"], r["workers"]), 1e9), axis=1)
    return summary.sort_values("_order").drop(columns="_order").reset_index(drop=True)


def _cdf(values: pd.Series):
    ordered = values.dropna().sort_values().to_numpy()
    if len(ordered) == 0:
        return ordered, ordered
    cdf = pd.Series(range(1, len(ordered) + 1), dtype="float64").to_numpy() / len(ordered)
    return ordered, cdf


def _save(fig, out_dir: Path, name: str, fmt: str) -> None:
    """Write a figure to out_dir/name.fmt at SAVE_DPI and close it."""
    out_dir.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_dir / f"{name}.{fmt}", dpi=SAVE_DPI)
    plt.close(fig)


def _xclip(all_runs: pd.DataFrame, metric: str, q: float):
    """Right x-limit for a CDF: the metric's q-quantile clipped to a positive
    value, or None if the metric column is all-NaN."""
    vals = all_runs[metric].dropna()
    if vals.empty:
        return None
    x = vals.quantile(q)
    if not np.isfinite(x) or x <= 0:
        x = float(vals.max()) or 1.0
    return x


# -----------------------------------------------------------------------------
# One self-contained function per figure. They intentionally repeat the layout
# rather than share a renderer so each can be tuned independently (figsize, axis
# limits, scales, legend, ...). Only pure data/IO helpers (_cdf, _xclip, _save,
# aggregate_tps, serial_aggregate_tps) are shared.
# -----------------------------------------------------------------------------


def fig_block_latency_cdf(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """Per-executor CDF panels of per-block latency; one curve per worker count,
    serial overlaid as a dashed reference."""
    metric, x_label, name = "block_latency_ms", "Block latency (ms)", "block-latency-cdf"
    executors = [e for e in EXECUTOR_ORDER if e in set(all_runs["executor"].unique())]
    x_right = _xclip(all_runs, metric, 0.99)
    if not executors or x_right is None:
        return
    serial = all_runs.loc[all_runs["executor"] == "serial"]
    workers = sorted(w for w in all_runs["workers"].unique() if w > 0)

    fig, axes = plt.subplots(1, len(executors), figsize=(7.5, 1), sharey=True)
    if len(executors) == 1:
        axes = [axes]
    for ax, executor in zip(axes, executors):
        subset = all_runs.loc[all_runs["executor"] == executor]
        # Every curve in this panel is a shade of the executor's own color
        # (light = few workers, dark = many), so the panel reads as one executor
        # at a glance while worker counts remain distinguishable.
        wcolors = worker_shades(EXECUTOR_COLORS.get(executor, "#888888"), workers)
        for wv, group in subset.groupby("workers", sort=True):
            xs, cdf = _cdf(group[metric])
            if len(xs):
                label = f"{wv} worker" if wv == 1 else f"{wv} workers"
                ax.plot(xs, cdf, color=wcolors.get(wv, "#888888"), label=label)
        if not serial.empty:
            xs, cdf = _cdf(serial[metric])
            if len(xs):
                ax.plot(xs, cdf, color=EXECUTOR_COLORS["serial"], linestyle="--", label="Serial")
        ax.set_title(EXECUTOR_LABELS.get(executor, executor), pad=0)
        ax.set_xlabel(x_label, labelpad=0)
        ax.set_xlim(left=0, right=x_right)
        ax.set_ylim(bottom=0, top=1)
    # One legend stands in for all panels, so its handles are grayscale (the same
    # light-to-dark ramp as the panels, on a neutral gray) rather than the last
    # panel's hue: only the light-to-dark ordering carries meaning.
    gray_shades = worker_shades("#333333", workers)
    handles = [
        Line2D([], [], color=gray_shades[w], 
               label=f"{w} worker" if w == 1 else f"{w} workers")
        for w in workers
    ]
    if not serial.empty:
        handles.append(Line2D([], [], color=EXECUTOR_COLORS["serial"], linestyle="--",
                              label="Serial"))
    axes[-1].legend(handles=handles, loc=(1, -0.32), handlelength=1.2)
    axes[0].set_ylabel("ECDF", labelpad=0)
    axes[0].set_yticks([0, 0.5, 1])
    plt.subplots_adjust(left=0.048, right=0.894, top=0.89, bottom=0.28, wspace=0.04)
    _save(fig, out_dir, name, fmt)


def fig_block_throughput_cdf(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """Per-executor CDF panels of per-block throughput; one curve per worker
    count, serial overlaid as a dashed reference."""
    metric, x_label, name = "throughput_tps", "Throughput (tps)", "block-throughput-cdf"
    executors = [e for e in EXECUTOR_ORDER if e in set(all_runs["executor"].unique())]
    x_right = _xclip(all_runs, metric, 0.99)
    if not executors or x_right is None:
        return
    serial = all_runs.loc[all_runs["executor"] == "serial"]
    workers = sorted(w for w in all_runs["workers"].unique() if w > 0)
    wcolors = {w: WORKER_COLOR_CYCLE[i % len(WORKER_COLOR_CYCLE)] for i, w in enumerate(workers)}

    fig, axes = plt.subplots(1, len(executors), figsize=(2.4 * len(executors), 2.0), sharey=True)
    if len(executors) == 1:
        axes = [axes]
    for ax, executor in zip(axes, executors):
        subset = all_runs.loc[all_runs["executor"] == executor]
        for wv, group in subset.groupby("workers", sort=True):
            xs, cdf = _cdf(group[metric])
            if len(xs):
                ax.plot(xs, cdf, color=wcolors.get(wv, "#888888"), label=f"{wv}w")
        if not serial.empty:
            xs, cdf = _cdf(serial[metric])
            if len(xs):
                ax.plot(xs, cdf, color=EXECUTOR_COLORS["serial"], linestyle="--", label="serial")
        ax.set_title(EXECUTOR_LABELS.get(executor, executor))
        ax.set_xlabel(x_label)
        ax.set_xlim(left=0, right=x_right)
        ax.set_ylim(bottom=0, top=1)
        if ax.get_legend_handles_labels()[0]:
            ax.legend()
    axes[0].set_ylabel("CDF")
    fig.tight_layout()
    _save(fig, out_dir, name, fmt)


def fig_reexecutes_cdf(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """Per-executor CDF panels of the per-block reexecution count. Serial never
    re-executes, so it is omitted."""
    metric, x_label, name = "reexecutes", "Reexecutions per block", "reexecutes-cdf"
    executors = [e for e in EXECUTOR_ORDER if e in set(all_runs["executor"].unique())]
    x_right = _xclip(all_runs, metric, 0.99)
    if not executors or x_right is None:
        return
    workers = sorted(w for w in all_runs["workers"].unique() if w > 0)
    wcolors = {w: WORKER_COLOR_CYCLE[i % len(WORKER_COLOR_CYCLE)] for i, w in enumerate(workers)}

    fig, axes = plt.subplots(1, len(executors), figsize=(2.4 * len(executors), 2.0), sharey=True)
    if len(executors) == 1:
        axes = [axes]
    for ax, executor in zip(axes, executors):
        subset = all_runs.loc[all_runs["executor"] == executor]
        for wv, group in subset.groupby("workers", sort=True):
            xs, cdf = _cdf(group[metric])
            if len(xs):
                ax.plot(xs, cdf, color=wcolors.get(wv, "#888888"), label=f"{wv}w")
        ax.set_title(EXECUTOR_LABELS.get(executor, executor))
        ax.set_xlabel(x_label)
        ax.set_xlim(left=0, right=x_right)
        ax.set_ylim(bottom=0, top=1)
        if ax.get_legend_handles_labels()[0]:
            ax.legend()
    axes[0].set_ylabel("CDF")
    fig.tight_layout()
    _save(fig, out_dir, name, fmt)


def fig_reexec_time_ratio_cdf(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """Per-executor CDF panels of reexecution_time / reexecution_first_execution_time
    (< 1 means re-execution is faster). Serial omitted."""
    metric = "reexecution_time_ratio"
    x_label = "reexecution_time / reexecution_first_execution_time"
    name = "reexecution-time-ratio-cdf"
    executors = [e for e in EXECUTOR_ORDER if e in set(all_runs["executor"].unique())]
    x_right = _xclip(all_runs, metric, 0.99)
    if not executors or x_right is None:
        return
    workers = sorted(w for w in all_runs["workers"].unique() if w > 0)
    wcolors = {w: WORKER_COLOR_CYCLE[i % len(WORKER_COLOR_CYCLE)] for i, w in enumerate(workers)}

    fig, axes = plt.subplots(1, len(executors), figsize=(2.4 * len(executors), 2.0), sharey=True)
    if len(executors) == 1:
        axes = [axes]
    for ax, executor in zip(axes, executors):
        subset = all_runs.loc[all_runs["executor"] == executor]
        for wv, group in subset.groupby("workers", sort=True):
            xs, cdf = _cdf(group[metric])
            if len(xs):
                ax.plot(xs, cdf, color=wcolors.get(wv, "#888888"), label=f"{wv}w")
        ax.set_title(EXECUTOR_LABELS.get(executor, executor))
        ax.set_xlabel(x_label)
        ax.set_xlim(left=0, right=x_right)
        ax.set_ylim(bottom=0, top=1)
        if ax.get_legend_handles_labels()[0]:
            ax.legend()
    axes[0].set_ylabel("CDF")
    fig.tight_layout()
    _save(fig, out_dir, name, fmt)


def aggregate_tps(group: pd.DataFrame) -> float:
    """sum(txns) / sum(block_latency_ns) * 1e9 over the rows in ``group``."""
    total_ns = group["block_latency_ns"].sum()
    if total_ns <= 0:
        return float("nan")
    return float(group["txns"].sum()) / float(total_ns) * 1e9


def aggregate_gps(group: pd.DataFrame) -> float:
    """sum(gas) / sum(block_latency_ns) * 1e9 over the rows in ``group``
    (gas per second), or NaN if no row carries IBP gas metadata. Rows without
    gas are excluded from both numerator and denominator so the ratio stays
    consistent."""
    with_gas = group.loc[group["gas"].notna()]
    total_ns = with_gas["block_latency_ns"].sum()
    if with_gas.empty or total_ns <= 0:
        return float("nan")
    return float(with_gas["gas"].sum()) / float(total_ns) * 1e9


def fig_block_latency_cdf_cross(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """Single-panel cross-executor CDF of per-block latency at each executor's max
    worker count; serial overlaid as the baseline."""
    metric, x_label, name = "block_latency_ms", "Block latency (ms)", "block-latency-cdf-cross-executor"
    x_right = _xclip(all_runs, metric, 0.99)
    if all_runs.empty or x_right is None:
        return
    fig, ax = plt.subplots(figsize=(3.5, 2))
    for executor in [e for e in EXECUTOR_ORDER if e in set(all_runs["executor"].unique())]:
        subset = all_runs.loc[all_runs["executor"] == executor]
        mw = int(subset["workers"].max())
        xs, cdf = _cdf(subset.loc[subset["workers"] == mw][metric])
        if len(xs):
            ax.plot(xs, cdf, color=EXECUTOR_COLORS.get(executor, "#888888"), 
                    label=f"{EXECUTOR_LABELS.get(executor, executor)} ({mw}w)")
    serial = all_runs.loc[all_runs["executor"] == "serial"]
    if not serial.empty:
        xs, cdf = _cdf(serial[metric])
        ax.plot(xs, cdf, color=EXECUTOR_COLORS["serial"], linestyle="--", label="Serial")
    ax.set_xlabel(x_label)
    ax.set_ylabel("CDF")
    ax.set_xlim(left=0, right=x_right)
    ax.set_ylim(bottom=0, top=1)
    ax.legend()
    fig.tight_layout()
    _save(fig, out_dir, name, fmt)


def fig_block_latency_ccdf_cross(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """Single-panel cross-executor complementary CDF of per-block latency at each
    executor's max worker count: the share of blocks, in percent, at least as slow
    as x. Both axes are logarithmic so the tail, not the bulk, is legible; each
    curve ends at its slowest block (y = 100/blocks). Same panel size and margins as
    the vs-workers figures, and no in-plot legend (the shared executor legend strip
    identifies the colors)."""
    metric, name = "block_latency_ms", "block-latency-ccdf-cross-executor"
    parallel = all_runs.loc[all_runs["executor"] != "serial"]
    if parallel.empty:
        return
    fig, ax = plt.subplots(figsize=(1.875, 1.0))
    floor = 1.0
    for executor in [e for e in EXECUTOR_ORDER if e in set(parallel["executor"].unique())]:
        subset = parallel.loc[parallel["executor"] == executor]
        mw = int(subset["workers"].max())
        xs, cdf = _cdf(subset.loc[subset["workers"] == mw, metric])
        if len(xs) == 0:
            continue
        # Fraction of blocks with latency >= xs[i]: (n - i) / n, i.e. 1 - cdf + 1/n.
        ccdf = 1.0 - cdf + 1.0 / len(xs)
        floor = min(floor, 1.0 / len(xs))
        ax.plot(xs / 1000.0, 100.0 * ccdf, color=EXECUTOR_COLORS.get(executor, "#888888"),
                label=f"{EXECUTOR_LABELS.get(executor, executor)} ({mw}w)")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlim(left=0.1, right=6)
    ax.set_xticks([0.1, 0.3, 1, 3])
    ax.xaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:g}"))
    ax.xaxis.set_minor_locator(ticker.NullLocator())
    # Percent with plain tick labels ("0.01", "1", "100") rather than powers of
    # ten, which need a much wider left margin. The top limit leaves room for
    # the "100" label inside the figure.
    ax.set_ylim(bottom=100.0 * floor / 2, top=200)
    ax.set_yticks([0.01, 1, 100])
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:g}"))
    ax.yaxis.set_minor_locator(ticker.NullLocator())
    ax.set_xlabel("Block time (s)", labelpad=0)
    ax.set_ylabel("CCDF (%)", labelpad=0)
    # Left margin a touch wider than the vs-workers figures (0.165): "0.01" is
    # one character wider than their tick labels.
    plt.subplots_adjust(left=0.19, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, name, fmt)


def fig_tail_latency_vs_workers(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """One line per parallel engine: the TAIL_QUANTILE (P99.9) of per-block latency
    vs worker count; serial as a horizontal dashed reference. Same layout as
    fig_throughput_vs_workers. A quantile rather than the maximum, because a single
    oversized block (some block-level runs carry a few) sets the maximum."""
    parallel = all_runs.loc[all_runs["executor"] != "serial"]
    if parallel.empty:
        return
    fig, ax = plt.subplots(figsize=(1.875, 1))
    for executor in [e for e in EXECUTOR_ORDER if e in set(parallel["executor"].unique())]:
        subset = parallel.loc[parallel["executor"] == executor]
        xs, ys = [], []
        for wv, group in subset.groupby("workers", sort=True):
            tail = group["block_latency_ms"].quantile(TAIL_QUANTILE)
            if np.isfinite(tail):
                xs.append(int(wv))
                ys.append(float(tail) / 1000.0)
        if xs:
            ax.plot(xs, ys, color=EXECUTOR_COLORS.get(executor, "#888888"),
                    marker=EXECUTOR_MARKERS.get(executor, "o"),
                    label=EXECUTOR_LABELS.get(executor, executor))
    serial = all_runs.loc[all_runs["executor"] == "serial"]
    if not serial.empty:
        ax.axhline(float(serial["block_latency_ms"].quantile(TAIL_QUANTILE)) / 1000.0,
                   color=EXECUTOR_COLORS["serial"], linestyle="--", label="Serial")
    ax.set_xticks(sorted(int(w) for w in parallel["workers"].unique() if w > 0))
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel(f"P{TAIL_QUANTILE * 100:g} (s)", labelpad=0.5)
    ax.set_ylim(bottom=0)
    # Whole-second ticks only, so the labels fit the margins the other
    # vs-workers figures use.
    ax.yaxis.set_major_locator(ticker.MultipleLocator(1))
    ax.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{v:g}"))
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, "tail-latency-vs-workers", fmt)


def fig_block_throughput_cdf_cross(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """Single-panel cross-executor CDF of per-block throughput at each executor's max
    worker count; serial overlaid as the baseline."""
    metric, x_label, name = "throughput_tps", "Throughput (tps)", "block-throughput-cdf-cross-executor"
    x_right = _xclip(all_runs, metric, 0.99)
    if all_runs.empty or x_right is None:
        return
    fig, ax = plt.subplots(figsize=(3.5, 2))
    for executor in [e for e in EXECUTOR_ORDER if e in set(all_runs["executor"].unique())]:
        subset = all_runs.loc[all_runs["executor"] == executor]
        mw = int(subset["workers"].max())
        xs, cdf = _cdf(subset.loc[subset["workers"] == mw][metric])
        if len(xs):
            ax.plot(xs, cdf, color=EXECUTOR_COLORS.get(executor, "#888888"),
                    label=f"{EXECUTOR_LABELS.get(executor, executor)} ({mw}w)")
    serial = all_runs.loc[all_runs["executor"] == "serial"]
    if not serial.empty:
        xs, cdf = _cdf(serial[metric])
        ax.plot(xs, cdf, color=EXECUTOR_COLORS["serial"], linestyle="--", label="Serial")
    ax.set_xlabel(x_label)
    ax.set_ylabel("CDF")
    ax.set_xlim(left=0, right=x_right)
    ax.set_ylim(bottom=0, top=1)
    ax.legend()
    fig.tight_layout()
    _save(fig, out_dir, name, fmt)


def fig_executor_legend(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """Standalone legend-only strip shared by the executor figures (the vs-workers
    plots carry no in-plot legend to save space): one marked-line entry per parallel
    engine present, in canonical order, plus the dashed Serial reference."""
    executors = [e for e in EXECUTOR_ORDER if e in set(all_runs["executor"].unique())]
    if not executors:
        return
    handles = [
        Line2D([], [], color=EXECUTOR_COLORS.get(e, "#888888"),
               marker=EXECUTOR_MARKERS.get(e, "o"), 
               label=EXECUTOR_LABELS.get(e, e))
        for e in executors
    ]
    if (all_runs["executor"] == "serial").any():
        handles.append(Line2D([], [], color=EXECUTOR_COLORS["serial"], linestyle="--",
                              label="Serial"))
    fig = plt.figure(figsize=(4.2, 0.11))
    fig.legend(handles=handles,  loc="lower center", bbox_to_anchor=(0.50, -0.38), ncol=len(handles),
               handletextpad=0.2, handlelength=0.9, columnspacing=0.3, borderaxespad=0)
    _save(fig, out_dir, "executor-legend", fmt)

    # Two-row variant for single-column figures, where the one-row strip would
    # have to shrink below a readable size. Matplotlib fills legend columns top
    # to bottom, so reorder the handles to keep the strip's reading order (left
    # to right, then the second row).
    nrows = 2
    ncol = -(-len(handles) // nrows)
    by_column = [handles[r * ncol + c] for c in range(ncol) for r in range(nrows)
                 if r * ncol + c < len(handles)]
    fig = plt.figure(figsize=(3.6, 0.26))
    fig.legend(handles=by_column, loc="center", ncol=ncol, handletextpad=0.2,
               handlelength=0.9, columnspacing=1.0, labelspacing=0.15, borderaxespad=0)
    _save(fig, out_dir, "executor-legend-compact", fmt)


def fig_throughput_vs_workers(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """One line per parallel engine: aggregate throughput vs worker count; serial as
    a horizontal dashed reference."""
    parallel = all_runs.loc[all_runs["executor"] != "serial"]
    if parallel.empty:
        return
    serial_value = serial_aggregate_tps(all_runs)
    fig, ax = plt.subplots(figsize=(1.875, 1))
    for executor in [e for e in EXECUTOR_ORDER if e in set(parallel["executor"].unique())]:
        subset = parallel.loc[parallel["executor"] == executor]
        xs, ys = [], []
        for wv, group in subset.groupby("workers", sort=True):
            tps = aggregate_tps(group)
            if np.isfinite(tps):
                xs.append(int(wv))
                ys.append(tps/1000.0)
        if xs:
            ax.plot(xs, ys, color=EXECUTOR_COLORS.get(executor, "#888888"),
                    marker=EXECUTOR_MARKERS.get(executor, "o"), 
                    label=EXECUTOR_LABELS.get(executor, executor))
    if serial_value is not None and np.isfinite(serial_value):
        ax.axhline(serial_value/1000.0, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   label="Serial")
    ax.set_xticks(sorted(int(w) for w in parallel["workers"].unique() if w > 0))
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel("Tput (ktps)", labelpad=0.5)
    ax.set_ylim(bottom=0)
    # ax.legend()
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, "throughput-vs-workers", fmt)


def fig_gas_throughput_vs_workers(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """One line per parallel engine: aggregate gas throughput (Mgas/s) vs worker
    count; serial as a horizontal dashed reference. Same layout as
    fig_throughput_vs_workers. Per-block gas comes from the IBP metadata
    (`total_gas`); skipped if no run carries it."""
    if all_runs["gas"].isna().all():
        print("gas-throughput-vs-workers: no IBP gas metadata joined; skipping")
        return
    parallel = all_runs.loc[all_runs["executor"] != "serial"]
    if parallel.empty:
        return
    serial_value = serial_aggregate_gps(all_runs)
    fig, ax = plt.subplots(figsize=(1.875, 1))
    for executor in [e for e in EXECUTOR_ORDER if e in set(parallel["executor"].unique())]:
        subset = parallel.loc[parallel["executor"] == executor]
        xs, ys = [], []
        for wv, group in subset.groupby("workers", sort=True):
            gps = aggregate_gps(group)
            if np.isfinite(gps):
                xs.append(int(wv))
                ys.append(gps / 1e8)
        if xs:
            ax.plot(xs, ys, color=EXECUTOR_COLORS.get(executor, "#888888"),
                    marker=EXECUTOR_MARKERS.get(executor, "o"),
                    label=EXECUTOR_LABELS.get(executor, executor))
    if serial_value is not None and np.isfinite(serial_value):
        ax.axhline(serial_value / 1e8, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   label="Serial")
    ax.set_xticks(sorted(int(w) for w in parallel["workers"].unique() if w > 0))
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel('Gas/s ($\\times10^8$)', labelpad=0.5)
    ax.set_ylim(bottom=0)
    # Wider left margin than the tps figure: three-digit Mgas/s ticks.
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, "gas-throughput-vs-workers", fmt)


def fig_reexecutes_vs_workers(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """One line per parallel engine: mean per-block reexecution count vs worker
    count. Serial never re-executes, so it is omitted. Skipped if no run carries
    reexecution data."""
    parallel = all_runs.loc[all_runs["executor"] != "serial"]
    if parallel.empty or parallel["reexecutes"].dropna().empty:
        return
    fig, ax = plt.subplots(figsize=(1.875, 1.0))
    for executor in [e for e in EXECUTOR_ORDER if e in set(parallel["executor"].unique())]:
        subset = parallel.loc[parallel["executor"] == executor]
        xs, ys = [], []
        for wv, group in subset.groupby("workers", sort=True):
            mean_reexec = group["reexecutes"].mean()
            if np.isfinite(mean_reexec):
                xs.append(int(wv))
                ys.append(float(mean_reexec) / 1000)
        if xs:
            ax.plot(xs, ys, color=EXECUTOR_COLORS.get(executor, "#888888"),
                    marker=EXECUTOR_MARKERS.get(executor, "o"), 
                    label=EXECUTOR_LABELS.get(executor, executor))
    ax.set_xticks(sorted(int(w) for w in parallel["workers"].unique() if w > 0))
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel("Count", labelpad=0.5)
    formatter = ticker.FuncFormatter(lambda v, _: f"{v:.0f}k" if v > 0 else "0")
    ax.yaxis.set_major_formatter(formatter)
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, "reexecutes-vs-workers", fmt)


def fig_speedup_vs_workers(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """One line per parallel engine: aggregate-throughput speedup over serial vs
    worker count; serial reference at 1x. Skipped if there is no serial baseline."""
    parallel = all_runs.loc[all_runs["executor"] != "serial"]
    serial_value = serial_aggregate_tps(all_runs)
    if parallel.empty or not serial_value or not np.isfinite(serial_value):
        return
    fig, ax = plt.subplots(figsize=(3.5, 2))
    for executor in [e for e in EXECUTOR_ORDER if e in set(parallel["executor"].unique())]:
        subset = parallel.loc[parallel["executor"] == executor]
        xs, ys = [], []
        for wv, group in subset.groupby("workers", sort=True):
            tps = aggregate_tps(group)
            if np.isfinite(tps):
                xs.append(int(wv))
                ys.append(tps / serial_value)
        if xs:
            ax.plot(xs, ys, color=EXECUTOR_COLORS.get(executor, "#888888"),
                    marker=EXECUTOR_MARKERS.get(executor, "o"), 
                    label=EXECUTOR_LABELS.get(executor, executor))
    ax.axhline(1.0, color=EXECUTOR_COLORS["serial"], linestyle="--", label="Serial")
    ax.set_xticks(sorted(int(w) for w in parallel["workers"].unique() if w > 0))
    ax.set_xlabel("worker count")
    ax.set_ylabel("Speedup x")
    ax.set_ylim(bottom=0)
    ax.legend()
    fig.tight_layout()
    _save(fig, out_dir, "speedup-vs-workers", fmt)


def build_packing_table(
    all_runs: pd.DataFrame, serial_tps: float | None
) -> pd.DataFrame:
    """Per worker-count, per engine: mean txns, latency stats, aggregate tps,
    speedup over serial.

    NOTE (§5.3 Table 3): two columns from the paper table are intentionally
    *not* emitted here because the underlying data is not in the CSVs we
    consume: (1) per-worker utilization, which needs per-block per-worker gas
    logs, and (2) fee-revenue change, which needs a separate fee-update model
    applied to the repacked-block gas totals. See the explicit TODO block in
    main().
    """
    parallel = all_runs.loc[all_runs["executor"].isin(PACKING_ENGINES)]
    worker_counts = sorted(int(w) for w in parallel["workers"].unique() if w > 0)

    rows: list[dict[str, object]] = []
    for workers in worker_counts:
        row: dict[str, object] = {"workers": workers}
        for engine in PACKING_ENGINES:
            group = parallel.loc[
                (parallel["executor"] == engine) & (parallel["workers"] == workers)
            ]
            if group.empty:
                row[f"{engine}_mean_txns_per_block"] = float("nan")
                row[f"{engine}_mean_latency_ms"] = float("nan")
                row[f"{engine}_p99_latency_ms"] = float("nan")
                row[f"{engine}_aggregate_tps"] = float("nan")
                row[f"{engine}_speedup_over_serial"] = float("nan")
                row[f"{engine}_blocks"] = 0
                continue
            agg_tps = aggregate_tps(group)
            row[f"{engine}_mean_txns_per_block"] = float(group["txns"].mean())
            row[f"{engine}_mean_latency_ms"] = float(group["block_latency_ms"].mean())
            row[f"{engine}_p99_latency_ms"] = float(group["block_latency_ms"].quantile(0.99))
            row[f"{engine}_aggregate_tps"] = agg_tps
            row[f"{engine}_speedup_over_serial"] = (
                agg_tps / serial_tps if serial_tps and np.isfinite(serial_tps) else float("nan")
            )
            # Row count helps spot truncated runs (e.g. seqval at 4/6 workers).
            row[f"{engine}_blocks"] = int(len(group))
        rows.append(row)

    return pd.DataFrame(rows)


def build_resource_overhead_table(all_runs: pd.DataFrame) -> pd.DataFrame:
    """Per (executor, workers): mean CPU utilization and disk IO metrics."""
    columns = [
        "cpu_utilization_percent",
        "cache_disk_read_iops",
        "cache_disk_write_iops",
        "cache_disk_read_bytes_per_second",
        "cache_disk_write_bytes_per_second",
    ]
    grouped = all_runs.groupby(["executor", "workers"], as_index=False)
    rows: list[dict[str, object]] = []
    for (executor, workers), group in grouped:
        row: dict[str, object] = {
            "executor": executor,
            "workers": int(workers),
            "blocks": int(len(group)),
        }
        for col in columns:
            mean_label = f"mean_{col}"
            if col not in group.columns:
                row[mean_label] = float("nan")
            else:
                row[mean_label] = float(group[col].mean(skipna=True))
        rows.append(row)

    ordering = {pair: i for i, pair in enumerate(config_order(all_runs))}
    df = pd.DataFrame(rows)
    df["_order"] = df.apply(
        lambda r: ordering.get((r["executor"], int(r["workers"])), 1e9), axis=1
    )
    return df.sort_values("_order").drop(columns="_order").reset_index(drop=True)


def serial_aggregate_tps(all_runs: pd.DataFrame) -> float | None:
    serial = all_runs.loc[all_runs["executor"] == "serial"]
    if serial.empty:
        return None
    tps = aggregate_tps(serial)
    return tps if np.isfinite(tps) else None


def serial_aggregate_gps(all_runs: pd.DataFrame) -> float | None:
    serial = all_runs.loc[all_runs["executor"] == "serial"]
    if serial.empty:
        return None
    gps = aggregate_gps(serial)
    return gps if np.isfinite(gps) else None


def print_summary(summary: pd.DataFrame) -> None:
    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", 200)
    columns = [
        "executor", "workers", "blocks", "txns_total",
        "latency_ms_mean", "latency_ms_p50", "latency_ms_p95", "latency_ms_p99",
        "tps_mean", "tps_p50", "tps_p95", "tps_p99", "tps_aggregate", "gps_aggregate",
    ]
    print(summary.loc[:, [c for c in columns if c in summary.columns]].to_string(index=False))


def report_truncated_runs(all_runs: pd.DataFrame) -> None:
    """Surface configurations whose post-warmup row count is materially below
    the dataset median, so the reader knows the aggregates from those rows
    are less reliable. We don't drop them -- they're still informative."""
    counts = all_runs.groupby(["executor", "workers"]).size().reset_index(name="blocks")
    if counts.empty:
        return
    median = counts["blocks"].median()
    threshold = 0.5 * median
    truncated = counts.loc[counts["blocks"] < threshold]
    if not truncated.empty:
        print(f"Note: truncated runs detected (rows < 50% of median {median:.0f}):")
        for _, row in truncated.iterrows():
            print(
                f"  - {row['executor']} @ {int(row['workers'])}w: {int(row['blocks'])} blocks"
            )


def make_plots(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """Render the full figure set for `all_runs` into out_dir. Each fig_* function is
    self-contained (its own layout/limits) so it can be tuned independently."""
    out_dir.mkdir(parents=True, exist_ok=True)
    fig_block_latency_cdf(all_runs, out_dir, fmt)
    # fig_block_throughput_cdf(all_runs, out_dir, fmt)
    # fig_block_latency_cdf_cross(all_runs, out_dir, fmt)
    # fig_block_throughput_cdf_cross(all_runs, out_dir, fmt)
    fig_block_latency_ccdf_cross(all_runs, out_dir, fmt)
    fig_tail_latency_vs_workers(all_runs, out_dir, fmt)
    fig_executor_legend(all_runs, out_dir, fmt)
    fig_throughput_vs_workers(all_runs, out_dir, fmt)
    fig_gas_throughput_vs_workers(all_runs, out_dir, fmt)
    # fig_speedup_vs_workers(all_runs, out_dir, fmt)
    fig_reexecutes_vs_workers(all_runs, out_dir, fmt)
    # fig_reexecutes_cdf(all_runs, out_dir, fmt)
    # fig_reexec_time_ratio_cdf(all_runs, out_dir, fmt)


def main() -> int:
    args = parse_args()
    if not args.directory.is_dir():
        raise FileNotFoundError(f"directory does not exist: {args.directory}")
    files = sorted(p for p in args.directory.glob(args.pattern) if p.is_file())
    if not files:
        raise FileNotFoundError(
            f"no files matched pattern {args.pattern!r} in directory {args.directory}"
        )

    # The IBP metadata join supplies per-block gas (gas/s figure) and, under
    # --voluntary-only, the `forced` flag. Without --voluntary-only a missing
    # IBP directory just disables the gas/s figure.
    ibp_dir = args.ibp_dir
    if not ibp_dir.is_dir():
        if args.voluntary_only:
            raise FileNotFoundError(f"IBP directory does not exist: {ibp_dir}")
        print(
            f"Note: IBP directory {ibp_dir} not found; per-block gas (gas/s "
            "throughput figure) unavailable. Pass --ibp-dir to enable it."
        )
        ibp_dir = None
    all_runs = load_benchmarks(
        files,
        warmup_rows=args.warmup_rows,
        ibp_dir=ibp_dir,
        require_ibp=args.voluntary_only,
    )
    summary = build_summary(all_runs)
    serial_tps = serial_aggregate_tps(all_runs)

    args.output_dir.mkdir(parents=True, exist_ok=True)
    summary.to_csv(args.output_dir / "latency_throughput_summary.csv", index=False)

    # Full plot set.
    make_plots(all_runs, args.output_dir, args.format)

    # Second plot set restricted to voluntarily-emitted blocks (forced=0 in the
    # IBP metadata), written to a voluntary/ subdirectory. Blocks the packer was
    # forced to cut -- e.g. batch-boundary tail blocks that ran out of
    # transactions -- are excluded.
    if args.voluntary_only:
        if "voluntary" not in all_runs.columns or all_runs["voluntary"].isna().all():
            raise ValueError(
                "--voluntary-only was set but no IBP `forced` data could be "
                f"joined (looked under {args.ibp_dir}); cannot resolve "
                "voluntarily-emitted blocks."
            )
        mask = all_runs["voluntary"].fillna(False).astype(bool)
        filtered = all_runs.loc[mask]
        # A run whose blocks are ALL force-emitted would vanish from the
        # voluntary plot set entirely; fall back to its first block (rows are
        # in execution order) so the run still appears, and say so.
        empty_files = sorted(set(all_runs["file"]) - set(filtered["file"]))
        if empty_files:
            print(
                "WARNING: no voluntarily-emitted blocks in "
                f"{', '.join(empty_files)}; including each run's first block "
                "in the voluntary plot set instead."
            )
            firsts = (
                all_runs[all_runs["file"].isin(empty_files)]
                .groupby("file", sort=False)
                .head(1)
            )
            filtered = pd.concat([filtered, firsts])
        filtered = filtered.reset_index(drop=True)
        dropped = len(all_runs) - len(filtered)
        sub = args.output_dir / "voluntary"
        print(
            f"Voluntary-only set: dropped {dropped} of {len(all_runs)} blocks that "
            f"were force-emitted (forced=1); writing plots to {sub}"
        )
        if not filtered.empty:
            make_plots(filtered, sub, args.format)

    # --- Tables: packing characterization + resource overhead.
    #
    # TODO: requires additional instrumentation -- the following §5.3
    # artifacts are intentionally NOT produced here because the source CSVs
    # do not carry the required signals:
    #   * Worker idle fraction (Figure 10) -- needs a per-block per-worker
    #     gas-consumed series (workerGas) that the runtime does not log to
    #     the macrobench CSV today.
    #   * Utilization column of Table 3 -- same per-worker gas requirement
    #     as the idle-fraction plot.
    #   * Fee-revenue change projection -- needs a separate model plus the
    #     chain's fee-update rule applied to repacked-block gas totals; the
    #     repacked CSVs do not expose per-block fees.
    packing = build_packing_table(all_runs, serial_tps)
    packing.to_csv(args.output_dir / "packing-characterization.csv", index=False)

    resource = build_resource_overhead_table(all_runs)
    resource.to_csv(args.output_dir / "resource-overhead.csv", index=False)

    report_truncated_runs(all_runs)

    extra = " (plus a voluntary/ filtered plot set)" if args.voluntary_only else ""
    print(
        f"Wrote summary + 9 plots and 2 supplementary tables to {args.output_dir}{extra}"
    )
    if args.print_table:
        print()
        print_summary(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
