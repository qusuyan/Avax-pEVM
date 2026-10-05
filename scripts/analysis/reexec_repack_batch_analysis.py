#!/usr/bin/env python3
"""Macrobenchmark analysis for the filler ablation of the repacked blocks:
throughput and reexecutions over *filler ratio* at a fixed worker count and
batch size.

Companion to reexec_repack_analysis.py, which sweeps the worker count. Here the
worker count and batch size are fixed and the swept variable is the filler
ratio: the supply of synthetic filler transactions the builder may draw on, as a
multiple of the stream's gas (repack.sh --filler-control ratio --filler-p
<ratio>). Under the per-worker (cw-lazyopen75) layout most blocks are forced out
mostly empty at the batch boundary; fillers top those blocks up, and this study
measures what that does to executor throughput. The executor identities (labels,
colors, markers, canonical order), the per-block metric derivation, the aggregate
throughput helpers and the executor legend strip are imported from
reexec_repack_analysis.py so the two figure sets read identically.

Input: benchmark CSVs named
``<backend>+parallel-<executor>-<base|delta>-<workers>-batch-<batch>-filler-<ratio>.csv``
(one per swept executor x filler ratio) plus, for executors that were not swept,
``<backend>+parallel-<executor>-<base|delta>-<workers>-batch-<batch>.csv``. An
executor with a single unswept file (block-stm and sequential-validate replay the
block-level sequential-fill layout, whose blocks are full with or without
fillers) is drawn as a constant line across the whole filler-ratio range. A
``<backend>+serial.csv`` file, if present, is the serial baseline and is drawn as
a dashed reference as in the worker-sweep figures. One worker count is analysed
per run, chosen with --workers; when the directory holds a single worker count it
is picked automatically, otherwise --workers is required. Outputs go to
<directory>/analysis/<workers>w by default.

Each run is joined row-for-row to its IBP metadata file (--ibp-dir, default
<directory>/../ibp-abl; ``<layout>-<workers>-batch-<batch>[-filler-<ratio>].csv``)
for the block's ``total_gas`` (gas/s throughput; total_gas includes filler gas,
i.e. it is what the executor ran). The serial baseline replays the full corpus
and joins to ``sequential-fill-1-ibp.csv`` (--serial-ibp; looked up in --ibp-dir
and then in the sibling ibp-full/ directory). Every block of every run is kept:
forced blocks are the mechanism under study and there is no trimming beyond the
usual --warmup-rows at the head of each file.

Emits, per worker count:
  * latency_throughput_summary.csv -- per (executor, filler ratio) block count,
                                  latency percentiles, aggregate tps and gas/s.
  * executor-legend            -- legend strip shared with the worker-sweep figures.
  * throughput-vs-filler       -- aggregate tps vs filler ratio, one line per swept
                                  executor, unswept executors as horizontal lines,
                                  serial as a dashed reference.
  * gas-throughput-vs-filler   -- same in gas/s; skipped without IBP gas metadata.
  * reexecutes-vs-filler       -- mean per-block reexecution count vs filler ratio.
  * block-latency-cdf          -- per-executor CDF panels of block latency, one
                                  curve per filler ratio (light = low ratio),
                                  serial overlaid dashed.
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
from matplotlib.lines import Line2D

# Shared with the worker-sweep analysis: importing it also applies the common
# rcParams styling at module load.
from reexec_repack_analysis import (
    DEFAULT_WARMUP_ROWS,
    EXECUTOR_COLORS,
    EXECUTOR_LABELS,
    EXECUTOR_MARKERS,
    EXECUTOR_ORDER,
    EXECUTORS,
    LATENCY_COLUMNS,
    OPTIONAL_COLUMNS,
    _cdf,
    _save,
    _xclip,
    aggregate_gps,
    aggregate_tps,
    fig_executor_legend,
    ibp_layout_for_stem,
    load_ibp_metadata,
    worker_shades,
)

# ``<backend>+parallel-<executor>-<base|delta>-<workers>-batch-<batch>[-filler-<ratio>]``.
# The filler ratio is kept as the raw string too, so the matching IBP file name
# can be rebuilt verbatim (``0.8046`` must not be re-formatted).
SWEEP_FILE_RE = re.compile(
    r".*\+parallel-(?P<executor>"
    + "|".join(re.escape(name) for name in EXECUTORS)
    + r")-(?P<txn_state>base|delta)-(?P<workers>\d+)-batch-(?P<batch>\d+)"
    r"(?:-filler-(?P<filler>\d+(?:\.\d+)?))?$"
)
SERIAL_IBP_NAME = "sequential-fill-1-ibp.csv"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "directory",
        type=Path,
        nargs="?",
        default=Path("data/repacked-abl"),
        help="Directory containing the filler-sweep benchmark CSVs "
        "(default: %(default)s).",
    )
    parser.add_argument(
        "--pattern",
        default="*.csv",
        help="Glob pattern for selecting files inside the directory (default: %(default)s).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Worker count of the sweep to analyse, i.e. the <workers> part of the "
        "file names (default: the only worker count present; required when the "
        "directory holds several).",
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
        help="Directory to write the summary CSV and plots (default: "
        "<directory>/analysis/<workers>w).",
    )
    parser.add_argument(
        "--ibp-dir",
        type=Path,
        default=None,
        help="Directory containing the filler-sweep IBP metadata CSVs "
        "(<layout>-<workers>-batch-<batch>[-filler-<ratio>].csv), which supply "
        "each block's `total_gas`. If the directory or a run's file is missing, "
        "that run has no gas/s data (default: <directory>/../ibp-abl).",
    )
    parser.add_argument(
        "--serial-ibp",
        type=Path,
        default=None,
        help="IBP metadata CSV for the serial baseline (default: "
        f"{SERIAL_IBP_NAME} in --ibp-dir, else in its sibling ibp-full/).",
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
    args = parser.parse_args()
    if args.ibp_dir is None:
        args.ibp_dir = args.directory.parent / "ibp-abl"
    if args.format == "pgf":
        matplotlib.use("pgf")
        matplotlib.rcParams.update({
            "pgf.texsystem": "pdflatex",    # Use pdflatex, xelatex, or lualatex
            "font.family": "serif",         # Match document font family
            "text.usetex": True,            # Process text/math via LaTeX
            "pgf.rcfonts": False,           # Prevent Matplotlib from forcing its own fonts
        })
    return args


def parse_metadata(file_stem: str) -> dict[str, object] | None:
    """Run metadata for a file stem: executor, txn_state, workers, batch, filler
    (float, or NaN for an unswept run) and filler_str (the raw ratio text, or
    None). The serial baseline (``<backend>+serial``) has executor 'serial' and
    no workers/batch. None for a file that is not part of the study."""
    if file_stem.endswith("+serial"):
        return {
            "executor": "serial", "txn_state": "serial", "workers": None,
            "batch": None, "filler": np.nan, "filler_str": None,
        }
    match = SWEEP_FILE_RE.match(file_stem)
    if match is None:
        return None
    filler = match.group("filler")
    return {
        "executor": match.group("executor"),
        "txn_state": match.group("txn_state"),
        "workers": int(match.group("workers")),
        "batch": int(match.group("batch")),
        "filler": np.nan if filler is None else float(filler),
        "filler_str": filler,
    }


def filler_label(ratio: float) -> str:
    """Label for a filler ratio; an unswept run (NaN) ran without fillers."""
    return "none" if pd.isna(ratio) else f"{ratio:g}"


def ibp_path_for(file_stem: str, metadata: dict[str, object], ibp_dir: Path) -> Path:
    """Path to the IBP metadata CSV of a sweep run: the layout the run replayed
    (see reexec_repack_analysis.ibp_layout_for_stem) at this worker count and
    batch size, with the run's filler suffix if it has one."""
    name = f"{ibp_layout_for_stem(file_stem)}-{metadata['workers']}-batch-{metadata['batch']}"
    if metadata["filler_str"] is not None:
        name += f"-filler-{metadata['filler_str']}"
    return ibp_dir / f"{name}.csv"


def serial_ibp_path(ibp_dir: Path, override: Path | None) -> Path:
    """Where the serial baseline's IBP metadata lives: the explicit override, else
    SERIAL_IBP_NAME in ibp_dir, else in the sibling ibp-full/ directory. ibp_dir
    need not exist (the sibling lookup still applies); if nothing is found the
    first candidate is returned so the caller can report it as missing."""
    if override is not None:
        return override
    candidates = (ibp_dir / SERIAL_IBP_NAME, ibp_dir.parent / "ibp-full" / SERIAL_IBP_NAME)
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return candidates[0]


def read_benchmark(
    path: Path,
    metadata: dict[str, object],
    warmup_rows: int,
    ibp_path: Path | None,
) -> pd.DataFrame:
    wanted = set(LATENCY_COLUMNS) | set(OPTIONAL_COLUMNS)
    frame = pd.read_csv(path, usecols=lambda c: c in wanted)
    missing = sorted(set(LATENCY_COLUMNS) - set(frame.columns))
    if missing:
        raise ValueError(f"{path} is missing expected columns: {', '.join(missing)}")
    for col in OPTIONAL_COLUMNS:
        if col not in frame.columns:
            frame[col] = np.nan

    # Row position within the raw file == the IBP block_index (one row per
    # repacked block, execution order, from 0). Captured before the warmup slice
    # so it still aligns with the IBP metadata afterwards.
    frame["ibp_block_index"] = np.arange(len(frame))
    frame["file"] = path.stem
    for key in ("executor", "txn_state", "workers", "batch", "filler"):
        frame[key] = metadata[key]

    # Join the IBP metadata by block_index for `total_gas` (gas/s throughput).
    frame["gas"] = np.nan
    if ibp_path is not None and not ibp_path.is_file():
        print(
            f"Note: IBP metadata for {path.name} not found at {ibp_path}; "
            "per-block gas (gas/s) unavailable for this run."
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
            print(f"Note: {ibp_path.name} has no 'total_gas' column; gas/s unavailable for {path.name}.")

    if len(frame) <= warmup_rows:
        raise ValueError(
            f"{path} has {len(frame)} rows, not enough after skipping {warmup_rows} warmup rows"
        )
    frame = frame.iloc[warmup_rows:].reset_index(drop=True)

    # Per-block latency and throughput, as in reexec_repack_analysis.read_benchmark.
    frame["block_latency_ns"] = (
        frame["exec_time_ns"] + frame["validation_time_ns"] + frame["commit_time_ns"]
    )
    frame["block_latency_ms"] = frame["block_latency_ns"] / 1_000_000
    latency_s = frame["block_latency_ns"] / 1_000_000_000
    frame["throughput_tps"] = frame["txns"] / latency_s.where(latency_s > 0)
    frame["throughput_gps"] = frame["gas"] / latency_s.where(latency_s > 0)
    return frame


def load_benchmarks(
    directory: Path,
    pattern: str,
    warmup_rows: int,
    ibp_dir: Path | None,
    serial_ibp: Path,
    only_workers: int | None,
) -> tuple[pd.DataFrame, int, int]:
    """Load every sweep run in ``directory`` at worker count ``only_workers``
    (auto-picked when the directory holds a single count), plus the serial
    baseline if present, into one frame; returns it with the worker count and
    the (single) batch size. ``ibp_dir`` None means no sweep IBP metadata;
    ``serial_ibp`` is the serial baseline's IBP file (may not exist)."""
    runs: list[tuple[Path, dict[str, object]]] = []
    serial: tuple[Path, dict[str, object]] | None = None
    available: dict[int, int] = {}
    for path in sorted(p for p in directory.glob(pattern) if p.is_file()):
        metadata = parse_metadata(path.stem)
        if metadata is None:
            print(f"Note: {path.name} is not a filler-sweep run; skipping")
            continue
        if metadata["executor"] == "serial":
            if serial is not None:
                raise ValueError(f"several serial baselines in {directory}: {serial[0].name}, {path.name}")
            serial = (path, metadata)
            continue
        runs.append((path, metadata))
        workers = int(metadata["workers"])
        available[workers] = available.get(workers, 0) + 1
    if not runs:
        raise FileNotFoundError(
            f"no <...>-<workers>-batch-<batch>[-filler-<ratio>].csv runs matched "
            f"{pattern!r} in {directory}"
        )
    if only_workers is None:
        if len(available) != 1:
            raise ValueError(
                f"{directory} holds filler sweeps at several worker counts "
                f"({', '.join(f'{w}w' for w in sorted(available))}); pick one with --workers"
            )
        (only_workers,) = available
    elif only_workers not in available:
        raise FileNotFoundError(
            f"no runs at {only_workers}w in {directory}; available: "
            + ", ".join(f"{w}w" for w in sorted(available))
        )
    runs = [(p, m) for p, m in runs if int(m["workers"]) == only_workers]
    batches = sorted({int(m["batch"]) for _, m in runs})
    if len(batches) != 1:
        raise ValueError(
            f"runs at {only_workers}w in {directory} mix batch sizes {batches}; the "
            "filler sweep expects a single batch size per worker count"
        )
    (batch,) = batches
    seen: dict[tuple[str, str], str] = {}
    for path, m in runs:
        key = (str(m["executor"]), filler_label(m["filler"]))
        if key in seen:
            raise ValueError(
                f"{path.name} and {seen[key]} are both {m['executor']} at filler "
                f"{key[1]}; expected one run per (executor, filler ratio)"
            )
        seen[key] = path.name
    for executor in {str(m["executor"]) for _, m in runs}:
        labels = {filler_label(m["filler"]) for _, m in runs if m["executor"] == executor}
        if "none" in labels and len(labels) > 1:
            raise ValueError(
                f"{executor} at {only_workers}w has both an unswept run and "
                "filler-ratio runs; expected one or the other"
            )

    frames = [
        read_benchmark(
            path, metadata, warmup_rows,
            None if ibp_dir is None else ibp_path_for(path.stem, metadata, ibp_dir),
        )
        for path, metadata in runs
    ]
    if serial is not None:
        path, metadata = serial
        frames.append(read_benchmark(path, metadata, warmup_rows, serial_ibp))
    return pd.concat(frames, ignore_index=True), only_workers, batch


def executors_present(all_runs: pd.DataFrame) -> list[str]:
    """Parallel executors in canonical order (serial is handled separately)."""
    present = set(all_runs["executor"].unique())
    return [e for e in EXECUTOR_ORDER if e in present]


def swept_ratios(all_runs: pd.DataFrame) -> list[float]:
    """Every filler ratio that appears in any swept run, ascending."""
    return sorted(float(r) for r in all_runs["filler"].dropna().unique())


def serial_runs(all_runs: pd.DataFrame) -> pd.DataFrame:
    return all_runs.loc[all_runs["executor"] == "serial"]


def build_summary(all_runs: pd.DataFrame) -> pd.DataFrame:
    def pct(column: str, q: float):
        return (column, lambda s, q=q: s.quantile(q))

    # `filler` is NaN for unswept runs and serial, and workers/batch are None for
    # serial: keep those groups (dropna=False) rather than silently losing them.
    keys = ["executor", "workers", "batch", "filler", "txn_state", "file"]
    grouped = all_runs.groupby(keys, dropna=False)
    summary = grouped.agg(
        blocks=("block_number", "size"),
        txns_total=("txns", "sum"),
        latency_ms_mean=("block_latency_ms", "mean"),
        latency_ms_p50=pct("block_latency_ms", 0.50),
        latency_ms_p95=pct("block_latency_ms", 0.95),
        latency_ms_p99=pct("block_latency_ms", 0.99),
        tps_mean=("throughput_tps", "mean"),
        reexecutes_mean=("reexecutes", "mean"),
    )
    # Aggregate throughput: total txns (gas) / total latency over the run.
    total_latency_s = grouped["block_latency_ns"].sum() / 1_000_000_000
    summary["tps_aggregate"] = grouped["txns"].sum() / total_latency_s
    summary["gps_aggregate"] = grouped["gas"].sum(min_count=1) / total_latency_s
    summary = summary.reset_index()
    # Serial's None workers/batch turned these key columns float; keep them
    # integer (nullable) so the CSV reads 16, not 16.0.
    summary[["workers", "batch"]] = summary[["workers", "batch"]].astype("Int64")
    order = {e: i for i, e in enumerate(EXECUTOR_ORDER)}
    summary["_order"] = summary["executor"].map(lambda e: order.get(e, len(order)))
    return (
        summary.sort_values(["_order", "filler"], na_position="first")
        .drop(columns="_order").reset_index(drop=True)
    )


# -----------------------------------------------------------------------------
# One self-contained function per figure, as in reexec_repack_analysis.py.
# -----------------------------------------------------------------------------


def _filler_xaxis(ax, ratios: list[float]) -> tuple[float, float]:
    """Linear x-axis over the filler ratios with padding so end markers are not
    cut; returns the (left, right) limits so constant lines can span them."""
    span = ratios[-1] - ratios[0]
    pad = 0.05 * span if span > 0 else 0.1
    left, right = ratios[0] - pad, ratios[-1] + pad
    ax.set_xlim(left, right)
    ax.set_xlabel("Filler Pool ($\\times$)", labelpad=0)
    return left, right


def _per_filler_line(ax, all_runs: pd.DataFrame, value, x_left: float, x_right: float) -> None:
    """One line per parallel executor of ``value(group)`` over filler ratio: a
    marked line for a swept executor, a horizontal line spanning the axis for
    an unswept one, and a dashed horizontal reference for serial (if present)."""
    for executor in executors_present(all_runs):
        subset = all_runs.loc[all_runs["executor"] == executor]
        color = EXECUTOR_COLORS.get(executor, "#888888")
        label = EXECUTOR_LABELS.get(executor, executor)
        if subset["filler"].isna().all():
            y = value(subset)
            if np.isfinite(y):
                ax.hlines(y, x_left, x_right, color=color, linestyle="-", label=label)
            continue
        xs, ys = [], []
        for ratio, group in subset.groupby("filler", sort=True):
            y = value(group)
            if np.isfinite(y):
                xs.append(float(ratio))
                ys.append(y)
        if xs:
            ax.plot(xs, ys, color=color, marker=EXECUTOR_MARKERS.get(executor, "o"), label=label)
    serial = serial_runs(all_runs)
    if not serial.empty:
        y = value(serial)
        if np.isfinite(y):
            ax.axhline(y, color=EXECUTOR_COLORS["serial"], linestyle="--", label="Serial")


def fig_throughput_vs_filler(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """One line per executor: aggregate throughput (ktps) vs filler ratio."""
    ratios = swept_ratios(all_runs)
    if not ratios:
        print("throughput-vs-filler: no swept run; skipping")
        return
    fig, ax = plt.subplots(figsize=(1.875, 1))
    left, right = _filler_xaxis(ax, ratios)
    _per_filler_line(ax, all_runs, lambda g: aggregate_tps(g) / 1000.0, left, right)
    ax.set_ylabel("Tput (ktps)", labelpad=0.5)
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, "throughput-vs-filler", fmt)


def fig_gas_throughput_vs_filler(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """One line per executor: aggregate gas throughput (x1e8 gas/s) vs filler
    ratio. Skipped if no run carries IBP gas metadata."""
    ratios = swept_ratios(all_runs)
    if not ratios or all_runs["gas"].isna().all():
        print("gas-throughput-vs-filler: no swept run with IBP gas metadata; skipping")
        return
    fig, ax = plt.subplots(figsize=(1.875, 1))
    left, right = _filler_xaxis(ax, ratios)
    _per_filler_line(ax, all_runs, lambda g: aggregate_gps(g) / 1e8, left, right)
    ax.set_ylabel('Gas/s ($\\times10^8$)', labelpad=0.5)
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, "gas-throughput-vs-filler", fmt)


def fig_reexecutes_vs_filler(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """One line per executor: mean per-block reexecution count vs filler ratio.
    Serial never re-executes, so it is omitted. Skipped if no run carries
    reexecution data."""
    ratios = swept_ratios(all_runs)
    parallel = all_runs.loc[all_runs["executor"] != "serial"]
    if not ratios or parallel["reexecutes"].dropna().empty:
        return
    fig, ax = plt.subplots(figsize=(1.875, 1.0))
    left, right = _filler_xaxis(ax, ratios)
    _per_filler_line(ax, parallel, lambda g: float(g["reexecutes"].mean()) / 1000, left, right)
    ax.set_ylabel("Count", labelpad=0.5)
    ax.yaxis.set_major_formatter(
        ticker.FuncFormatter(lambda v, _: f"{v:.0f}k" if v > 0 else "0")
    )
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, "reexecutes-vs-filler", fmt)


def fig_block_latency_cdf(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    """Per-executor CDF panels of per-block latency; one curve per filler ratio,
    drawn as shades of the executor's color (light = low ratio, dark = high); an
    unswept executor draws its single run in its base color; serial (if present)
    is overlaid as a dashed reference in every panel."""
    metric, x_label, name = "block_latency_ms", "Block latency (ms)", "block-latency-cdf"
    executors = executors_present(all_runs)
    x_right = _xclip(all_runs, metric, 0.99)
    if not executors or x_right is None:
        return
    ratios = swept_ratios(all_runs)
    serial = serial_runs(all_runs)

    fig, axes = plt.subplots(1, len(executors), figsize=(1.5 * len(executors) + 1.5, 1), sharey=True)
    if len(executors) == 1:
        axes = [axes]
    for ax, executor in zip(axes, executors):
        subset = all_runs.loc[all_runs["executor"] == executor]
        base = EXECUTOR_COLORS.get(executor, "#888888")
        if subset["filler"].isna().all():
            xs, cdf = _cdf(subset[metric])
            if len(xs):
                ax.plot(xs, cdf, color=base, label="none")
        else:
            shades = worker_shades(base, ratios) if ratios else {}
            for ratio, group in subset.groupby("filler", sort=True):
                xs, cdf = _cdf(group[metric])
                if len(xs):
                    ax.plot(xs, cdf, color=shades.get(float(ratio), base), label=filler_label(ratio))
        if not serial.empty:
            xs, cdf = _cdf(serial[metric])
            if len(xs):
                ax.plot(xs, cdf, color=EXECUTOR_COLORS["serial"], linestyle="--", label="Serial")
        ax.set_title(EXECUTOR_LABELS.get(executor, executor), pad=0)
        ax.set_xlabel(x_label, labelpad=0)
        ax.set_xlim(left=0, right=x_right)
        ax.set_ylim(bottom=0, top=1)
    # One grayscale legend stands in for all panels: only the light-to-dark
    # ordering by filler ratio carries meaning.
    gray = worker_shades("#333333", ratios) if ratios else {}
    handles = [Line2D([], [], color=gray[r], label=filler_label(r)) for r in ratios]
    if not serial.empty:
        handles.append(Line2D([], [], color=EXECUTOR_COLORS["serial"], linestyle="--", label="Serial"))
    if handles:
        axes[-1].legend(handles=handles, loc=(1.02, -0.32), handlelength=1.2, title="filler",
                        title_fontsize=7, fontsize=7)
    axes[0].set_ylabel("ECDF", labelpad=0)
    axes[0].set_yticks([0, 0.5, 1])
    plt.subplots_adjust(left=0.07, right=0.86, top=0.84, bottom=0.28, wspace=0.04)
    _save(fig, out_dir, name, fmt)


def report_truncated_runs(all_runs: pd.DataFrame) -> None:
    """Surface sweep runs whose post-warmup row count is well below the median
    of the runs at the same filler ratio, i.e. truncated benchmark files."""
    parallel = all_runs.loc[all_runs["executor"] != "serial"]
    counts = parallel.groupby(["executor", "filler"], dropna=False).size().reset_index(name="blocks")
    if counts.empty:
        return
    median_by_filler = counts.groupby("filler", dropna=False)["blocks"].transform("median")
    truncated = counts.loc[counts["blocks"] < 0.5 * median_by_filler]
    if not truncated.empty:
        print("Note: truncated runs detected (rows < 50% of the median at that filler ratio):")
        for _, row in truncated.iterrows():
            print(f"  - {row['executor']} @ filler {filler_label(row['filler'])}: {int(row['blocks'])} blocks")


def print_summary(summary: pd.DataFrame) -> None:
    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", 200)
    columns = [
        "executor", "workers", "batch", "filler", "blocks", "txns_total",
        "latency_ms_mean", "latency_ms_p50", "latency_ms_p95", "latency_ms_p99",
        "tps_aggregate", "gps_aggregate", "reexecutes_mean",
    ]
    print(summary.loc[:, [c for c in columns if c in summary.columns]].to_string(index=False))


def make_plots(all_runs: pd.DataFrame, out_dir: Path, fmt: str) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    fig_executor_legend(all_runs, out_dir, fmt)
    fig_throughput_vs_filler(all_runs, out_dir, fmt)
    fig_gas_throughput_vs_filler(all_runs, out_dir, fmt)
    fig_reexecutes_vs_filler(all_runs, out_dir, fmt)
    fig_block_latency_cdf(all_runs, out_dir, fmt)


def main() -> int:
    args = parse_args()
    if not args.directory.is_dir():
        raise FileNotFoundError(f"directory does not exist: {args.directory}")
    # The serial baseline's IBP file is resolved from the un-nulled --ibp-dir so
    # the sibling ibp-full/ fallback still applies when ibp-abl/ itself is absent.
    serial_ibp = serial_ibp_path(args.ibp_dir, args.serial_ibp)
    ibp_dir = args.ibp_dir
    if not ibp_dir.is_dir():
        print(
            f"Note: IBP directory {ibp_dir} not found; per-block gas (gas/s) "
            "unavailable for the sweep runs. Pass --ibp-dir to enable it."
        )
        ibp_dir = None

    all_runs, workers, batch = load_benchmarks(
        args.directory, args.pattern, args.warmup_rows, ibp_dir, serial_ibp, args.workers
    )
    output_dir = args.output_dir or (args.directory / "analysis" / f"{workers}w")
    output_dir.mkdir(parents=True, exist_ok=True)

    summary = build_summary(all_runs)
    summary.to_csv(output_dir / "latency_throughput_summary.csv", index=False)
    make_plots(all_runs, output_dir, args.format)
    report_truncated_runs(all_runs)

    print(f"Wrote summary + plots to {output_dir} (workers fixed at {workers}, batch size {batch})")
    if args.print_table:
        print()
        print_summary(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
