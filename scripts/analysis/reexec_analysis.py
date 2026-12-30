#!/usr/bin/env python3

"""Analyze benchmark CSV files in a directory and save derived CSV output."""

from __future__ import annotations

import argparse
import re
from pathlib import Path

import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt

EXPECTED_COLUMNS = [
    "block_number",
    "exec_time_ns",
    "validation_time_ns",
    "commit_time_ns",
    "reexecutes",
]
OPTIONAL_COLUMNS = [
    "txns",
    "first_execution_time_ns",
    "reexecution_time_ns",
    "reexecution_first_execution_time_ns",
    "first_execution_finish_time_ns",
    "readset_validation_time_ns",
    "write_set_commit_time_ns",
    "storage_read_time_ns",
    "avg_first_execution_gas_ratio",
    "avg_readset_validation_gas_ratio",
    "avg_reexecution_gas_ratio",
    "avg_write_set_commit_gas_ratio",
    "cache_disk_read_requests",
    "cache_disk_write_requests",
    "cache_disk_read_iops",
    "cache_disk_write_iops",
    "cache_disk_read_bytes",
    "cache_disk_write_bytes",
    "cache_disk_read_bytes_per_second",
    "cache_disk_write_bytes_per_second",
    "cpu_utilization_percent",
]
COLUMN_ALIASES = {
    "firewood_disk_read_bytes": "cache_disk_read_bytes",
    "firewood_disk_write_bytes": "cache_disk_write_bytes",
    "firewood_disk_read_bytes_per_second": "cache_disk_read_bytes_per_second",
    "firewood_disk_write_bytes_per_second": "cache_disk_write_bytes_per_second",
}

SORT_COLUMNS = {
    "name": ["file"],
    "runtime": ["total_runtime_ns", "file"],
    "exec": ["exec_total_ns", "file"],
    "reexec": ["reexec_total", "file"],
}

# Recognized executors. The order is also the canonical plotting order, so
# adding a new executor here automatically slots it into all plots.
# Note: list the longer "deterministic-shared-gas" before "deterministic" so
# the regex alternation finds the more specific match first.
EXECUTORS = (
    "sequential-validate",
    "deterministic-shared-gas",
    "deterministic",
    "block-stm",
)
PARALLEL_FILE_RE = re.compile(
    r".*\+parallel-(?P<executor>"
    + "|".join(re.escape(name) for name in EXECUTORS)
    + r")-(?P<txn_state>base|delta)-(?P<workers>\d+)$"
)
LINE_STYLES = {
    "base": "--",
    "delta": "-",
}
COLOR_CYCLE = [
    "#1f77b4",
    "#ff7f0e",
    "#2ca02c",
    "#d62728",
    "#9467bd",
    "#8c564b",
]
EXECUTOR_COLORS = {
    "sequential-validate": "#4c78a8",
    "deterministic": "#e45756",
    "deterministic-shared-gas": "#f58518",
    "block-stm": "#54a24b",
}
EXECUTOR_LABELS = {
    "sequential-validate": "SeqVal",
    "deterministic": "Det",
    "deterministic-shared-gas": "Det+SharedGas",
    "block-stm": "BlockSTM",
}
DEFAULT_WARMUP_ROWS = 1000

# Worker-count suffix of a benchmark file stem, e.g. "...-delta-8" -> 8. Used to
# locate the IBP metadata file for --voluntary-only; intentionally independent
# of PARALLEL_FILE_RE so files whose executor is not in EXECUTORS (e.g.
# deterministic-prebuilt) can still be joined to their IBP metadata.
IBP_WORKERS_RE = re.compile(r"-(\d+)$")


# IBP (in-block-parallelism) metadata join, mirroring reexec_repack_analysis.py.
# reexec_repacked.sh's block_subdir_for_config decides which repacked-block
# layout -- and therefore which IBP metadata file -- each config replays:
# deterministic and deterministic-prebuilt replay the cross-worker layout; every
# other config, including serial, replays sequential-fill. The IBP file's
# `forced` column records whether each repacked block was emitted voluntarily
# (forced=0) or cut under duress (forced=1, e.g. the packer ran out of
# transactions at a batch boundary).
def ibp_layout_for_stem(file_stem: str) -> str:
    """'cw-lazyopen75' or 'sequential-fill' -- the repacked-block layout the given
    run replayed, matching block_subdir_for_config in reexec_repacked.sh."""
    if (
        "deterministic-prebuilt" in file_stem
        or "deterministic-delta" in file_stem
        or "deterministic-block-stm" in file_stem
    ):
        return "cw-lazyopen75"
    return "sequential-fill"


def ibp_path_for(file_stem: str, ibp_dir: Path) -> Path:
    """Path to the IBP metadata CSV for a run. Serial replays sequential-fill-1."""
    if file_stem.endswith("+serial"):
        return ibp_dir / "sequential-fill-1-ibp.csv"
    match = IBP_WORKERS_RE.search(file_stem)
    if match is None:
        raise ValueError(
            f"cannot determine worker count from {file_stem!r} to locate its IBP metadata"
        )
    return ibp_dir / f"{ibp_layout_for_stem(file_stem)}-{match.group(1)}-ibp.csv"


def load_ibp_forced(path: Path) -> pd.Series | None:
    """The `forced` column of an IBP metadata file, positionally indexed by
    block_index (blocks are logged one-per-row in execution order, from 0).
    Returns None when the file has no `forced` column (e.g. the sequential-fill
    IBP files are not always generated with it)."""
    meta = pd.read_csv(path, usecols=lambda c: c in {"block_index", "forced"})
    if "forced" not in meta.columns:
        return None
    if "block_index" in meta.columns:
        meta = meta.sort_values("block_index")
    return meta["forced"].reset_index(drop=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Read benchmark CSV files in a directory and summarize them with pandas."
    )
    parser.add_argument("directory", type=Path, help="Directory containing benchmark CSV files.")
    parser.add_argument(
        "--pattern",
        default="*.csv",
        help="Glob pattern for selecting files inside the directory (default: %(default)s).",
    )
    parser.add_argument(
        "--recursive",
        action="store_true",
        help="Search recursively under the given directory.",
    )
    parser.add_argument(
        "--warmup-rows",
        type=int,
        default=DEFAULT_WARMUP_ROWS,
        help=(
            "Number of initial rows to skip from each file as warmup "
            "(default: %(default)s). Lower this for small replay windows."
        ),
    )
    parser.add_argument(
        "--sort-by",
        choices=tuple(SORT_COLUMNS),
        default="name",
        help="How to order summary rows (default: %(default)s).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        help="Optional directory to write generated CSV summaries and plots.",
    )
    parser.add_argument(
        "--print-table",
        action="store_true",
        help="Print the summary and comparison tables to stdout as well.",
    )
    parser.add_argument(
        "--plot-type",
        choices=("speedup-cdf",),
        default="speedup-cdf",
        help="Plot type to generate when --output-dir is set (default: %(default)s).",
    )
    parser.add_argument(
        "--ibp-dir",
        type=Path,
        default=None,
        help="Directory containing the IBP (in-block-parallelism) metadata CSVs "
        "({cw-lazyopen75,sequential-fill}-{workers}-ibp.csv). Consulted by "
        "--voluntary-only to look up each block's `forced` flag "
        "(default: <directory>/../ibp).",
    )
    parser.add_argument(
        "--voluntary-only",
        action="store_true",
        help="Restrict the whole analysis to blocks the packer emitted "
        "voluntarily -- i.e. forced=0 in the corresponding IBP metadata file. "
        "Blocks forced out at a batch boundary (forced=1) are excluded. IBP "
        "files without a `forced` column are treated as all-voluntary (a note "
        "is printed).",
    )
    args = parser.parse_args()
    if args.ibp_dir is None:
        args.ibp_dir = args.directory.parent / "ibp"
    return args


def discover_files(directory: Path, pattern: str, recursive: bool) -> list[Path]:
    if not directory.is_dir():
        raise FileNotFoundError(f"directory does not exist: {directory}")

    iterator = directory.rglob(pattern) if recursive else directory.glob(pattern)
    return sorted(path for path in iterator if path.is_file())


def read_benchmark(
    path: Path,
    warmup_rows: int = DEFAULT_WARMUP_ROWS,
    ibp_dir: Path | None = None,
) -> pd.DataFrame:
    frame = pd.read_csv(path)
    frame = frame.rename(columns=COLUMN_ALIASES)
    missing = sorted(set(EXPECTED_COLUMNS) - set(frame.columns))
    if missing:
        missing_str = ", ".join(missing)
        raise ValueError(f"{path} is missing expected columns: {missing_str}")
    if len(frame) <= warmup_rows:
        raise ValueError(
            f"{path} has {len(frame)} rows, not enough after skipping {warmup_rows} warmup rows"
        )

    # Row position within the raw file == the IBP block_index (one row per
    # repacked block, execution order, from 0). Captured before the warmup slice
    # so it still aligns with the IBP metadata afterwards.
    frame["ibp_block_index"] = range(len(frame))

    frame = frame.iloc[warmup_rows:].reset_index(drop=True)
    for column in OPTIONAL_COLUMNS:
        if column not in frame.columns:
            frame[column] = pd.NA

    frame = frame.loc[:, EXPECTED_COLUMNS + OPTIONAL_COLUMNS + ["ibp_block_index"]].copy()
    frame["source_file"] = path.name
    frame["file"] = path.stem
    frame["total_runtime_ns"] = (
        frame["exec_time_ns"] + frame["validation_time_ns"] + frame["commit_time_ns"]
    )

    # Join the IBP `forced` flag by block_index so blocks can be split into
    # voluntarily-emitted (forced=0) vs forced-out (forced=1). Only attempted
    # when an IBP directory is supplied (i.e. under --voluntary-only); left NA
    # otherwise so the default analysis is unchanged.
    if ibp_dir is None:
        frame["forced"] = pd.NA
        frame["voluntary"] = pd.NA
    else:
        ibp_path = ibp_path_for(path.stem, ibp_dir)
        if not ibp_path.is_file():
            raise FileNotFoundError(
                f"IBP metadata for {path.name} not found at {ibp_path}; "
                "needed to resolve voluntarily-emitted blocks"
            )
        forced = load_ibp_forced(ibp_path)
        if forced is None:
            print(
                f"Note: {ibp_path.name} has no 'forced' column; treating all "
                f"{path.name} blocks as voluntarily emitted."
            )
            frame["forced"] = 0.0
            frame["voluntary"] = True
        else:
            idx = frame["ibp_block_index"]
            if int(idx.max()) >= len(forced):
                raise ValueError(
                    f"{path.name} has block_index up to {int(idx.max())} but "
                    f"{ibp_path.name} only has {len(forced)} rows"
                )
            frame["forced"] = forced.iloc[idx].to_numpy()
            frame["voluntary"] = frame["forced"] == 0
    return frame


def load_benchmarks(
    files: list[Path],
    warmup_rows: int = DEFAULT_WARMUP_ROWS,
    ibp_dir: Path | None = None,
) -> pd.DataFrame:
    frames = [read_benchmark(path, warmup_rows=warmup_rows, ibp_dir=ibp_dir) for path in files]
    return pd.concat(frames, ignore_index=True)


def build_summary(all_runs: pd.DataFrame) -> pd.DataFrame:
    summary = (
        all_runs.groupby(["file", "source_file"], as_index=False)
        .agg(
            rows=("block_number", "size"),
            txns_total=("txns", lambda s: s.sum(min_count=1)),
            exec_total_ns=("exec_time_ns", "sum"),
            validation_total_ns=("validation_time_ns", "sum"),
            commit_total_ns=("commit_time_ns", "sum"),
            reexec_total=("reexecutes", "sum"),
            first_execution_total_ns=("first_execution_time_ns", lambda s: s.sum(min_count=1)),
            reexecution_total_ns=("reexecution_time_ns", lambda s: s.sum(min_count=1)),
            reexecution_first_execution_total_ns=(
                "reexecution_first_execution_time_ns",
                lambda s: s.sum(min_count=1),
            ),
            first_execution_finish_avg_ns=("first_execution_finish_time_ns", "mean"),
            reexecution_phase_avg_ns=("reexecution_time_ns", "mean"),
            readset_validation_total_ns=(
                "readset_validation_time_ns", lambda s: s.sum(min_count=1)
            ),
            readset_validation_avg_ns=("readset_validation_time_ns", "mean"),
            write_set_commit_total_ns=(
                "write_set_commit_time_ns", lambda s: s.sum(min_count=1)
            ),
            write_set_commit_avg_ns=("write_set_commit_time_ns", "mean"),
            storage_read_total_ns=(
                "storage_read_time_ns", lambda s: s.sum(min_count=1)
            ),
            storage_read_avg_ns=("storage_read_time_ns", "mean"),
            first_execution_gas_ratio_avg=("avg_first_execution_gas_ratio", "mean"),
            readset_validation_gas_ratio_avg=(
                "avg_readset_validation_gas_ratio", "mean"
            ),
            reexecution_gas_ratio_avg=("avg_reexecution_gas_ratio", "mean"),
            write_set_commit_gas_ratio_avg=(
                "avg_write_set_commit_gas_ratio", "mean"
            ),
            exec_avg_ns=("exec_time_ns", "mean"),
            validation_avg_ns=("validation_time_ns", "mean"),
            commit_avg_ns=("commit_time_ns", "mean"),
            exec_p50_ns=("exec_time_ns", lambda s: s.quantile(0.50)),
            exec_p95_ns=("exec_time_ns", lambda s: s.quantile(0.95)),
            exec_max_ns=("exec_time_ns", "max"),
            reexec_avg=("reexecutes", "mean"),
            reexec_max=("reexecutes", "max"),
            total_runtime_ns=("total_runtime_ns", "sum"),
            cache_disk_read_iops_avg=("cache_disk_read_iops", "mean"),
            cache_disk_write_iops_avg=("cache_disk_write_iops", "mean"),
            cache_disk_read_bandwidth_bytes_per_second_avg=(
                "cache_disk_read_bytes_per_second",
                "mean",
            ),
            cache_disk_write_bandwidth_bytes_per_second_avg=(
                "cache_disk_write_bytes_per_second",
                "mean",
            ),
            cpu_utilization_avg_percent=("cpu_utilization_percent", "mean"),
        )
    )

    summary["first_execution_avg_per_txn_ns"] = (
        summary["first_execution_total_ns"] / summary["txns_total"]
    )
    invalid_first_execution = summary["txns_total"].isna() | (summary["txns_total"] <= 0)
    summary.loc[invalid_first_execution, "first_execution_avg_per_txn_ns"] = pd.NA

    summary["reexecution_avg_per_txn_ns"] = (
        summary["reexecution_total_ns"] / summary["reexec_total"]
    )
    invalid_reexecution = summary["reexec_total"].isna() | (summary["reexec_total"] <= 0)
    summary.loc[invalid_reexecution, "reexecution_avg_per_txn_ns"] = pd.NA

    summary["reexecution_first_execution_avg_per_txn_ns"] = (
        summary["reexecution_first_execution_total_ns"] / summary["reexec_total"]
    )
    summary.loc[invalid_reexecution, "reexecution_first_execution_avg_per_txn_ns"] = pd.NA
    summary["reexecution_speedup_vs_first_execution"] = (
        summary["reexecution_first_execution_avg_per_txn_ns"]
        / summary["reexecution_avg_per_txn_ns"]
    )
    invalid_speedup = (
        summary["reexecution_first_execution_avg_per_txn_ns"].isna()
        | summary["reexecution_avg_per_txn_ns"].isna()
        | (summary["reexecution_avg_per_txn_ns"] <= 0)
    )
    summary.loc[invalid_speedup, "reexecution_speedup_vs_first_execution"] = pd.NA

    summary["cache_disk_total_iops_avg"] = (
        summary["cache_disk_read_iops_avg"].fillna(0.0)
        + summary["cache_disk_write_iops_avg"].fillna(0.0)
    )
    iops_missing = summary["cache_disk_read_iops_avg"].isna() & summary["cache_disk_write_iops_avg"].isna()
    summary.loc[iops_missing, "cache_disk_total_iops_avg"] = pd.NA

    summary["cache_disk_total_bandwidth_bytes_per_second_avg"] = (
        summary["cache_disk_read_bandwidth_bytes_per_second_avg"].fillna(0.0)
        + summary["cache_disk_write_bandwidth_bytes_per_second_avg"].fillna(0.0)
    )
    bandwidth_missing = (
        summary["cache_disk_read_bandwidth_bytes_per_second_avg"].isna()
        & summary["cache_disk_write_bandwidth_bytes_per_second_avg"].isna()
    )
    summary.loc[bandwidth_missing, "cache_disk_total_bandwidth_bytes_per_second_avg"] = pd.NA

    for column in [
        "exec_total_ns",
        "validation_total_ns",
        "commit_total_ns",
        "total_runtime_ns",
        "exec_avg_ns",
        "validation_avg_ns",
        "commit_avg_ns",
        "first_execution_finish_avg_ns",
        "reexecution_phase_avg_ns",
        "readset_validation_total_ns",
        "readset_validation_avg_ns",
        "write_set_commit_total_ns",
        "write_set_commit_avg_ns",
        "storage_read_total_ns",
        "storage_read_avg_ns",
        "exec_p50_ns",
        "exec_p95_ns",
        "exec_max_ns",
        "first_execution_avg_per_txn_ns",
        "reexecution_avg_per_txn_ns",
        "reexecution_first_execution_avg_per_txn_ns",
    ]:
        summary[column.replace("_ns", "_ms")] = summary[column] / 1_000_000

    for column in [
        "cache_disk_read_bandwidth_bytes_per_second_avg",
        "cache_disk_write_bandwidth_bytes_per_second_avg",
        "cache_disk_total_bandwidth_bytes_per_second_avg",
    ]:
        summary[column.replace("_bytes_per_second_avg", "_mib_per_second_avg")] = (
            summary[column] / (1024 * 1024)
        )

    return summary


def sort_summary(summary: pd.DataFrame, sort_by: str) -> pd.DataFrame:
    sort_columns = SORT_COLUMNS[sort_by]
    ascending = sort_by == "name"
    return summary.sort_values(sort_columns, ascending=ascending).reset_index(drop=True)


def build_comparison(summary: pd.DataFrame) -> pd.DataFrame:
    baseline_rows = summary.loc[summary["file"].str.endswith("+serial")]
    if baseline_rows.empty:
        return pd.DataFrame()

    baseline = baseline_rows.iloc[0]
    comparison = summary.loc[summary["file"] != baseline["file"]].copy()
    if comparison.empty:
        return pd.DataFrame()

    comparison["baseline_file"] = baseline["file"]
    comparison["baseline_rows"] = int(baseline["rows"])
    comparison["baseline_total_runtime_ns"] = int(baseline["total_runtime_ns"])
    comparison["baseline_exec_total_ns"] = int(baseline["exec_total_ns"])
    comparison["baseline_reexec_total"] = int(baseline["reexec_total"])
    comparison["runtime_speedup_vs_serial"] = (
        baseline["total_runtime_ns"] / comparison["total_runtime_ns"]
    )
    comparison["exec_speedup_vs_serial"] = (
        baseline["exec_total_ns"] / comparison["exec_total_ns"]
    )
    comparison["delta_total_runtime_ns"] = (
        comparison["total_runtime_ns"] - baseline["total_runtime_ns"]
    )
    comparison["delta_exec_total_ns"] = comparison["exec_total_ns"] - baseline["exec_total_ns"]
    comparison["delta_reexec_total"] = comparison["reexec_total"] - baseline["reexec_total"]
    return comparison.reset_index(drop=True)


def filter_to_delta_runs(all_runs: pd.DataFrame) -> pd.DataFrame:
    """Drop parallel runs with txn_state=base. Keep serial baseline and delta runs."""
    metadata = all_runs["file"].map(parse_parallel_metadata)
    is_parallel_base = metadata.map(
        lambda m: isinstance(m, dict) and m.get("txn_state") == "base"
    )
    return all_runs.loc[~is_parallel_base].reset_index(drop=True)


def parse_parallel_metadata(file_name: str) -> dict[str, object] | None:
    match = PARALLEL_FILE_RE.match(file_name)
    if match is None:
        return None

    return {
        "executor": match.group("executor"),
        "txn_state": match.group("txn_state"),
        "workers": int(match.group("workers")),
    }


def build_parallel_summary(summary: pd.DataFrame) -> pd.DataFrame:
    metadata = summary["file"].map(parse_parallel_metadata)
    valid_rows = metadata.notna()
    parallel_summary = summary.loc[valid_rows].copy()
    if parallel_summary.empty:
        raise ValueError("no parallel benchmark files matched the expected naming pattern")

    metadata_frame = pd.DataFrame(metadata.loc[valid_rows].tolist(), index=parallel_summary.index)
    parallel_summary = pd.concat([parallel_summary, metadata_frame], axis=1)
    return parallel_summary.sort_values(["workers", "txn_state"]).reset_index(drop=True)


def build_latency_plot_summary(summary: pd.DataFrame) -> pd.DataFrame:
    baseline_rows = summary.loc[summary["file"].str.endswith("+serial")].copy()
    parallel_summary = build_parallel_summary(summary)

    frames = [parallel_summary]
    if not baseline_rows.empty:
        baseline_rows = baseline_rows.copy()
        baseline_rows["executor"] = "serial"
        baseline_rows["txn_state"] = "serial"
        baseline_rows["workers"] = 1
        frames.append(baseline_rows)

    return pd.concat(frames, ignore_index=True).sort_values(
        ["executor", "workers", "txn_state"]
    ).reset_index(drop=True)


def build_speedup_frame(all_runs: pd.DataFrame) -> pd.DataFrame:
    serial_rows = all_runs.loc[all_runs["file"].str.endswith("+serial")].copy()
    if serial_rows.empty:
        raise ValueError("cannot build speedup plot without a +serial baseline file")

    if serial_rows["file"].nunique() > 1:
        raise ValueError("found multiple serial baseline files; expected exactly one")

    serial_rows = serial_rows.loc[:, ["block_number", "exec_time_ns", "total_runtime_ns"]].rename(
        columns={
            "exec_time_ns": "serial_exec_time_ns",
            "total_runtime_ns": "serial_total_runtime_ns",
        }
    )

    parallel_rows = all_runs.loc[~all_runs["file"].str.endswith("+serial")].copy()
    metadata = parallel_rows["file"].map(parse_parallel_metadata)
    valid_rows = metadata.notna()
    parallel_rows = parallel_rows.loc[valid_rows].copy()
    metadata_frame = pd.DataFrame(metadata.loc[valid_rows].tolist(), index=parallel_rows.index)
    parallel_rows = pd.concat([parallel_rows, metadata_frame], axis=1)

    if parallel_rows.empty:
        raise ValueError("no parallel benchmark files matched the expected naming pattern")

    merged = parallel_rows.merge(serial_rows, on="block_number", how="inner", validate="many_to_one")
    if merged.empty:
        raise ValueError("no overlapping block numbers between serial and parallel runs")

    merged["speedup_vs_serial"] = (
        merged["serial_total_runtime_ns"] / merged["total_runtime_ns"]
    )
    merged["exec_speedup_vs_serial"] = merged["serial_exec_time_ns"] / merged["exec_time_ns"]
    return merged


def plot_speedup_cdf_per_executor(
    speedup_frame: pd.DataFrame,
    output_path: Path,
    speedup_column: str,
    title: str,
    x_label: str,
) -> None:
    """One CDF panel per executor; curves within a panel separated by
    (workers, txn_state). Color encodes worker count, line style encodes
    txn_state. Saves a single multi-panel figure."""
    output_path.parent.mkdir(parents=True, exist_ok=True)

    executors = [e for e in EXECUTORS if e in set(speedup_frame["executor"].unique())]
    if not executors:
        return
    workers = sorted(speedup_frame["workers"].unique())
    worker_colors = {w: COLOR_CYCLE[idx % len(COLOR_CYCLE)] for idx, w in enumerate(workers)}

    fig, axes = plt.subplots(1, len(executors), figsize=(6 * len(executors), 6), sharey=True)
    if len(executors) == 1:
        axes = [axes]
    for ax, executor in zip(axes, executors):
        subset = speedup_frame.loc[speedup_frame["executor"] == executor]
        grouped = subset.groupby(["workers", "txn_state"], sort=True)
        for (workers_value, txn_state), group in grouped:
            speedups = group[speedup_column].sort_values().to_numpy()
            cdf = pd.Series(range(1, len(speedups) + 1), dtype="float64") / len(speedups)
            ax.plot(
                speedups,
                cdf,
                color=worker_colors[workers_value],
                linestyle=LINE_STYLES.get(txn_state, "-."),
                linewidth=2,
                label=f"{txn_state} / {workers_value}w",
            )
        ax.axvline(1.0, color="#444444", linestyle=":", linewidth=1.5)
        ax.set_title(f"{EXECUTOR_LABELS.get(executor, executor)}")
        ax.set_xlabel(x_label)
        ax.set_xlim(left=0, right=4)
        ax.set_ylim(bottom=0, top=1)
        ax.grid(True, alpha=0.3)
        ax.legend(fontsize=8)
    axes[0].set_ylabel("CDF")
    fig.suptitle(title)
    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_speedup_cdf_cross_executor(
    speedup_frame: pd.DataFrame,
    output_path: Path,
    speedup_column: str,
    title: str,
    x_label: str,
) -> None:
    """Single CDF panel that cross-compares executors at the maximum worker
    count present in the data; one curve per (executor, txn_state)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)

    if speedup_frame.empty:
        return
    max_workers = int(speedup_frame["workers"].max())
    subset = speedup_frame.loc[speedup_frame["workers"] == max_workers]
    executors = [e for e in EXECUTORS if e in set(subset["executor"].unique())]
    if not executors:
        return

    fig, ax = plt.subplots(figsize=(10, 6))
    for executor in executors:
        for txn_state in ("base", "delta"):
            group = subset.loc[
                (subset["executor"] == executor) & (subset["txn_state"] == txn_state)
            ]
            if group.empty:
                continue
            speedups = group[speedup_column].sort_values().to_numpy()
            cdf = pd.Series(range(1, len(speedups) + 1), dtype="float64") / len(speedups)
            ax.plot(
                speedups,
                cdf,
                color=EXECUTOR_COLORS.get(executor, "#888888"),
                linestyle=LINE_STYLES.get(txn_state, "-."),
                linewidth=2,
                label=f"{EXECUTOR_LABELS.get(executor, executor)} / {txn_state}",
            )

    ax.axvline(1.0, color="#444444", linestyle=":", linewidth=1.5)
    ax.set_title(f"{title} ({max_workers} workers)")
    ax.set_xlabel(x_label)
    ax.set_ylabel("CDF")
    ax.set_xlim(left=0, right=4)
    ax.set_ylim(bottom=0, top=1)
    ax.grid(True, alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def _executors_in_summary(parallel_summary: pd.DataFrame) -> list[str]:
    """Parallel-execution flavors plus the synthetic 'serial' baseline (which
    we co-render on every per-executor panel as the worker=1 reference)."""
    present = set(parallel_summary["executor"].unique())
    return [executor for executor in EXECUTORS if executor in present]


def _serial_rows(parallel_summary: pd.DataFrame) -> pd.DataFrame:
    return parallel_summary.loc[parallel_summary["executor"] == "serial"]


def plot_latency_breakdown(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    """One stacked-bar panel per executor. Each panel: x=workers, stacked
    components, hatch by txn_state. The serial baseline is overlaid at
    workers=1 in every panel so the reader can read off the speedup."""
    output_path.parent.mkdir(parents=True, exist_ok=True)

    executors = _executors_in_summary(parallel_summary)
    if not executors:
        return
    serial = _serial_rows(parallel_summary)

    component_colors = {
        "first_execution_finish_avg_ms": "#4c78a8",
        "reexecution_phase_avg_ms": "#e45756",
        "validation_avg_ms": "#f58518",
        "commit_avg_ms": "#54a24b",
    }
    component_labels = {
        "first_execution_finish_avg_ms": "First speculative finish",
        "reexecution_phase_avg_ms": "Reexecution",
        "validation_avg_ms": "Validate",
        "commit_avg_ms": "Commit",
    }
    state_hatches = {"serial": "", "base": "//", "delta": ".."}

    fig, axes = plt.subplots(1, len(executors), figsize=(6 * len(executors), 6), sharey=True)
    if len(executors) == 1:
        axes = [axes]

    for ax, executor in zip(axes, executors):
        panel = pd.concat([
            parallel_summary.loc[parallel_summary["executor"] == executor],
            serial,
        ], ignore_index=True)
        workers = sorted(panel["workers"].unique())
        txn_states = [s for s in ("serial", "base", "delta") if s in set(panel["txn_state"])]
        x_positions = list(range(len(workers)))
        bar_width = 0.8 / max(len(txn_states), 1)

        for state_index, txn_state in enumerate(txn_states):
            state_rows = (
                panel.loc[panel["txn_state"] == txn_state]
                .set_index("workers")
                .reindex(workers)
            )
            offsets = [
                x + (state_index - (len(txn_states) - 1) / 2) * bar_width for x in x_positions
            ]
            bottoms = pd.Series(0.0, index=workers)
            for component in (
                "first_execution_finish_avg_ms",
                "reexecution_phase_avg_ms",
                "validation_avg_ms",
                "commit_avg_ms",
            ):
                values = state_rows[component].fillna(0.0)
                ax.bar(
                    offsets,
                    values,
                    bar_width,
                    bottom=bottoms.to_numpy(),
                    color=component_colors[component],
                    hatch=state_hatches.get(txn_state, ""),
                    edgecolor="#333333",
                    linewidth=0.7,
                )
                bottoms = bottoms + values

        ax.set_title(EXECUTOR_LABELS.get(executor, executor))
        ax.set_xlabel("Workers")
        ax.set_xticks(x_positions)
        ax.set_xticklabels([str(w) for w in workers])
        ax.grid(True, axis="y", alpha=0.3)

    axes[0].set_ylabel("Avg latency per block (ms)")
    component_handles = [
        plt.Rectangle((0, 0), 1, 1, color=component_colors[key], label=component_labels[key])
        for key in component_colors
    ]
    state_handles = [
        plt.Rectangle(
            (0, 0),
            1,
            1,
            facecolor="white",
            edgecolor="#333333",
            hatch=state_hatches.get(state, ""),
            label="serial" if state == "serial" else state,
        )
        for state in ("serial", "base", "delta")
    ]
    fig.legend(handles=component_handles + state_handles, loc="lower center", ncol=4)
    fig.suptitle("Average Latency Breakdown")
    fig.tight_layout(rect=[0, 0.06, 1, 0.95])
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_reexecution_counts(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    """One panel per executor; bars: workers × txn_state."""
    output_path.parent.mkdir(parents=True, exist_ok=True)

    plot_summary = parallel_summary.loc[parallel_summary["executor"] != "serial"].copy()
    if plot_summary.empty:
        return

    executors = _executors_in_summary(plot_summary)
    txns_per_block = (plot_summary["txns_total"] / plot_summary["rows"]).dropna()
    avg_txns_per_block = txns_per_block.mean() if not txns_per_block.empty else 0.0

    colors = {"base": "#4c78a8", "delta": "#f58518"}
    fig, axes = plt.subplots(1, len(executors), figsize=(6 * len(executors), 6), sharey=True)
    if len(executors) == 1:
        axes = [axes]

    for ax, executor in zip(axes, executors):
        subset = plot_summary.loc[plot_summary["executor"] == executor]
        workers = sorted(subset["workers"].unique())
        txn_states = [s for s in ("base", "delta") if s in set(subset["txn_state"])]
        x_positions = list(range(len(workers)))
        bar_width = 0.8 / max(len(txn_states), 1)
        for state_index, txn_state in enumerate(txn_states):
            state_rows = (
                subset.loc[subset["txn_state"] == txn_state]
                .set_index("workers")
                .reindex(workers)
            )
            offsets = [
                x + (state_index - (len(txn_states) - 1) / 2) * bar_width for x in x_positions
            ]
            ax.bar(
                offsets,
                state_rows["reexec_avg"].fillna(0.0),
                bar_width,
                color=colors.get(txn_state, "#888888"),
                edgecolor="#333333",
                linewidth=0.7,
                label=txn_state if ax is axes[0] else None,
            )
        ax.axhline(avg_txns_per_block, color="#000000", linewidth=1.5,
                   label="avg txns/block" if ax is axes[0] else None)
        ax.set_title(EXECUTOR_LABELS.get(executor, executor))
        ax.set_xlabel("Workers")
        ax.set_xticks(x_positions)
        ax.set_xticklabels([str(w) for w in workers])
        ax.grid(True, axis="y", alpha=0.3)

    axes[0].set_ylabel("Avg reexecutions per block")
    handles, labels = axes[0].get_legend_handles_labels()
    if handles:
        fig.legend(handles, labels, loc="lower center", ncol=len(labels))
    fig.suptitle("Average Reexecution Count")
    fig.tight_layout(rect=[0, 0.06, 1, 0.95])
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def _stacked_two_series_per_executor(
    parallel_summary: pd.DataFrame,
    output_path: Path,
    components: tuple[tuple[str, str, str], ...],
    title: str,
    y_label: str,
    require_column: str,
) -> None:
    """Internal helper: per-executor stacked bars over `components`, hatched by
    txn_state. `components` is (column, label, color) tuples."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    plot_summary = parallel_summary.loc[parallel_summary[require_column].notna()].copy()
    if plot_summary.empty:
        return

    executors = _executors_in_summary(plot_summary)
    if not executors:
        return
    serial = _serial_rows(plot_summary)

    state_hatches = {"serial": "", "base": "//", "delta": ".."}
    fig, axes = plt.subplots(1, len(executors), figsize=(6 * len(executors), 6), sharey=True)
    if len(executors) == 1:
        axes = [axes]

    for ax, executor in zip(axes, executors):
        panel = pd.concat([
            plot_summary.loc[plot_summary["executor"] == executor],
            serial,
        ], ignore_index=True)
        workers = sorted(panel["workers"].unique())
        txn_states = [s for s in ("serial", "base", "delta") if s in set(panel["txn_state"])]
        x_positions = list(range(len(workers)))
        bar_width = 0.8 / max(len(txn_states), 1)

        for state_index, txn_state in enumerate(txn_states):
            state_rows = (
                panel.loc[panel["txn_state"] == txn_state]
                .set_index("workers")
                .reindex(workers)
            )
            offsets = [
                x + (state_index - (len(txn_states) - 1) / 2) * bar_width for x in x_positions
            ]
            bottoms = pd.Series(0.0, index=workers)
            for col, _label, color in components:
                values = state_rows[col].fillna(0.0)
                ax.bar(
                    offsets,
                    values,
                    bar_width,
                    bottom=bottoms.to_numpy(),
                    color=color,
                    hatch=state_hatches.get(txn_state, ""),
                    edgecolor="#333333",
                    linewidth=0.7,
                )
                bottoms = bottoms + values

        ax.set_title(EXECUTOR_LABELS.get(executor, executor))
        ax.set_xlabel("Workers")
        ax.set_xticks(x_positions)
        ax.set_xticklabels([str(w) for w in workers])
        ax.grid(True, axis="y", alpha=0.3)

    axes[0].set_ylabel(y_label)
    component_handles = [
        plt.Rectangle((0, 0), 1, 1, color=color, label=label)
        for _col, label, color in components
    ]
    state_handles = [
        plt.Rectangle(
            (0, 0),
            1,
            1,
            facecolor="white",
            edgecolor="#333333",
            hatch=state_hatches.get(state, ""),
            label="serial" if state == "serial" else state,
        )
        for state in ("serial", "base", "delta")
    ]
    fig.legend(handles=component_handles + state_handles, loc="lower center", ncol=4)
    fig.suptitle(title)
    fig.tight_layout(rect=[0, 0.06, 1, 0.95])
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_iops(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    _stacked_two_series_per_executor(
        parallel_summary,
        output_path,
        (
            ("cache_disk_read_iops_avg", "Read IOPS", "#4c78a8"),
            ("cache_disk_write_iops_avg", "Write IOPS", "#f58518"),
        ),
        "Average Disk IOPS",
        "Average IOPS",
        "cache_disk_total_iops_avg",
    )


def plot_bandwidth(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    _stacked_two_series_per_executor(
        parallel_summary,
        output_path,
        (
            ("cache_disk_read_bandwidth_mib_per_second_avg", "Read bandwidth", "#4c78a8"),
            ("cache_disk_write_bandwidth_mib_per_second_avg", "Write bandwidth", "#f58518"),
        ),
        "Average Disk Bandwidth",
        "Average bandwidth (MiB/s)",
        "cache_disk_total_bandwidth_mib_per_second_avg",
    )


def plot_cpu_utilization(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    """One panel per executor, single-series bar grouped by txn_state."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    plot_summary = parallel_summary.loc[
        parallel_summary["cpu_utilization_avg_percent"].notna()
    ].copy()
    if plot_summary.empty:
        return

    executors = _executors_in_summary(plot_summary)
    if not executors:
        return
    serial = _serial_rows(plot_summary)

    colors = {"serial": "#7f7f7f", "base": "#4c78a8", "delta": "#f58518"}
    hatches = {"serial": "", "base": "//", "delta": ".."}

    fig, axes = plt.subplots(1, len(executors), figsize=(6 * len(executors), 6), sharey=True)
    if len(executors) == 1:
        axes = [axes]

    for ax, executor in zip(axes, executors):
        panel = pd.concat([
            plot_summary.loc[plot_summary["executor"] == executor],
            serial,
        ], ignore_index=True)
        workers = sorted(panel["workers"].unique())
        txn_states = [s for s in ("serial", "base", "delta") if s in set(panel["txn_state"])]
        x_positions = list(range(len(workers)))
        bar_width = 0.8 / max(len(txn_states), 1)
        for state_index, txn_state in enumerate(txn_states):
            state_rows = (
                panel.loc[panel["txn_state"] == txn_state]
                .set_index("workers")
                .reindex(workers)
            )
            offsets = [
                x + (state_index - (len(txn_states) - 1) / 2) * bar_width for x in x_positions
            ]
            ax.bar(
                offsets,
                state_rows["cpu_utilization_avg_percent"].fillna(0.0),
                bar_width,
                color=colors.get(txn_state, "#888888"),
                hatch=hatches.get(txn_state, ""),
                edgecolor="#333333",
                linewidth=0.7,
                label=txn_state if ax is axes[0] else None,
            )
        ax.set_title(EXECUTOR_LABELS.get(executor, executor))
        ax.set_xlabel("Workers")
        ax.set_xticks(x_positions)
        ax.set_xticklabels([str(w) for w in workers])
        ax.grid(True, axis="y", alpha=0.3)

    axes[0].set_ylabel("Average CPU utilization (%)")
    handles, labels = axes[0].get_legend_handles_labels()
    if handles:
        fig.legend(handles, labels, loc="lower center", ncol=len(labels))
    fig.suptitle("Average CPU Utilization")
    fig.tight_layout(rect=[0, 0.06, 1, 0.95])
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_execution_latencies(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    """Grid of (executor × metric) panels: rows = metric, columns = executor."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    plot_summary = parallel_summary.loc[
        parallel_summary["reexecution_first_execution_avg_per_txn_ms"].notna()
        | parallel_summary["reexecution_speedup_vs_first_execution"].notna()
    ].copy()
    if plot_summary.empty:
        return

    executors = _executors_in_summary(plot_summary)
    if not executors:
        return

    metrics = [
        ("reexecution_first_execution_avg_per_txn_ms", "Avg first-exec latency of reexecuted txns", "Latency (ms)"),
        ("reexecution_speedup_vs_first_execution", "Reexecution speedup vs first execution", "Speedup (x)"),
    ]
    colors = {"serial": "#7f7f7f", "base": "#4c78a8", "delta": "#f58518"}
    hatches = {"serial": "", "base": "//", "delta": ".."}

    fig, axes = plt.subplots(
        len(metrics), len(executors),
        figsize=(6 * len(executors), 5 * len(metrics)),
        squeeze=False,
        sharex="col",
    )

    for metric_row, (metric_column, metric_title, metric_y) in enumerate(metrics):
        for col_idx, executor in enumerate(executors):
            ax = axes[metric_row][col_idx]
            subset = plot_summary.loc[
                (plot_summary["executor"] == executor) & plot_summary[metric_column].notna()
            ]
            if subset.empty:
                ax.set_visible(False)
                continue
            workers = sorted(subset["workers"].unique())
            txn_states = [s for s in ("base", "delta") if s in set(subset["txn_state"])]
            x_positions = list(range(len(workers)))
            bar_width = 0.8 / max(len(txn_states), 1)
            for state_index, txn_state in enumerate(txn_states):
                state_rows = (
                    subset.loc[subset["txn_state"] == txn_state]
                    .set_index("workers")
                    .reindex(workers)
                )
                offsets = [
                    x + (state_index - (len(txn_states) - 1) / 2) * bar_width for x in x_positions
                ]
                ax.bar(
                    offsets,
                    state_rows[metric_column].fillna(0.0),
                    bar_width,
                    color=colors.get(txn_state, "#888888"),
                    hatch=hatches.get(txn_state, ""),
                    edgecolor="#333333",
                    linewidth=0.7,
                    label=txn_state if metric_row == 0 and col_idx == 0 else None,
                )
            ax.set_title(f"{EXECUTOR_LABELS.get(executor, executor)} — {metric_title}")
            ax.set_xlabel("Workers")
            ax.set_ylabel(metric_y)
            ax.set_xticks(x_positions)
            ax.set_xticklabels([str(w) for w in workers])
            ax.grid(True, axis="y", alpha=0.3)
            if metric_column == "reexecution_speedup_vs_first_execution":
                ax.axhline(1.0, color="#444444", linestyle=":", linewidth=1.5)

    handles, labels = axes[0][0].get_legend_handles_labels()
    if handles:
        fig.legend(handles, labels, loc="lower center", ncol=len(labels))
    fig.tight_layout(rect=[0, 0.04, 1, 1])
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_avg_e2e_latency(speedup_frame: pd.DataFrame, output_path: Path) -> None:
    """Single panel: mean per-block end-to-end latency vs workers, one line
    per executor. Serial baseline drawn as a horizontal reference."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if speedup_frame.empty:
        return

    executors = [e for e in EXECUTORS if e in set(speedup_frame["executor"].unique())]
    if not executors:
        return

    fig, ax = plt.subplots(figsize=(8, 5))
    for executor in executors:
        subset = speedup_frame.loc[speedup_frame["executor"] == executor]
        grouped = (
            subset.groupby("workers")["total_runtime_ns"].mean().sort_index() / 1_000_000
        )
        ax.plot(
            grouped.index.to_numpy(),
            grouped.to_numpy(),
            color=EXECUTOR_COLORS.get(executor, "#888888"),
            marker="o",
            linewidth=2,
            label=EXECUTOR_LABELS.get(executor, executor),
        )

    serial_mean_ms = speedup_frame["serial_total_runtime_ns"].mean() / 1_000_000
    ax.axhline(
        serial_mean_ms,
        color="#444444",
        linestyle="--",
        linewidth=1.5,
        label=f"Serial ({serial_mean_ms:.2f} ms)",
    )

    ax.set_title("Average Per-Block End-to-End Latency")
    ax.set_xlabel("Workers")
    ax.set_ylabel("Mean per-block latency (ms)")
    ax.grid(True, alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_avg_speedup(speedup_frame: pd.DataFrame, output_path: Path) -> None:
    """Two-panel line plot: mean per-block speedup vs workers, one line per
    executor. Left panel = total-runtime speedup, right panel = exec-only."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if speedup_frame.empty:
        return

    executors = [e for e in EXECUTORS if e in set(speedup_frame["executor"].unique())]
    if not executors:
        return

    metrics = [
        ("speedup_vs_serial", "Total-runtime speedup"),
        ("exec_speedup_vs_serial", "Execution-only speedup"),
    ]

    fig, axes = plt.subplots(1, len(metrics), figsize=(6 * len(metrics), 5), sharey=False)
    if len(metrics) == 1:
        axes = [axes]

    for ax, (metric_column, metric_title) in zip(axes, metrics):
        for executor in executors:
            subset = speedup_frame.loc[speedup_frame["executor"] == executor]
            grouped = (
                subset.groupby("workers")[metric_column].mean().sort_index()
            )
            ax.plot(
                grouped.index.to_numpy(),
                grouped.to_numpy(),
                color=EXECUTOR_COLORS.get(executor, "#888888"),
                marker="o",
                linewidth=2,
                label=EXECUTOR_LABELS.get(executor, executor),
            )
        ax.axhline(1.0, color="#444444", linestyle=":", linewidth=1.5)
        ax.set_title(metric_title)
        ax.set_xlabel("Workers")
        ax.set_ylabel("Mean per-block speedup vs serial")
        ax.grid(True, alpha=0.3)
        ax.legend()

    fig.suptitle("Average Per-Block Speedup vs Serial")
    fig.tight_layout(rect=[0, 0, 1, 0.95])
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_avg_txn_latency(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    """One panel per executor; grouped bars per worker count for
    avg-first-execution-per-txn vs avg-reexecution-per-txn latency.
    Serial (no reexecution) overlays at workers=1 as a reference."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    plot_summary = parallel_summary.loc[
        parallel_summary["first_execution_avg_per_txn_ms"].notna()
        | parallel_summary["reexecution_avg_per_txn_ms"].notna()
    ].copy()
    if plot_summary.empty:
        return

    executors = _executors_in_summary(plot_summary)
    if not executors:
        return

    metrics = [
        ("first_execution_avg_per_txn_ms", "First execution", "#4c78a8"),
        ("reexecution_avg_per_txn_ms", "Reexecution", "#e45756"),
    ]

    fig, axes = plt.subplots(1, len(executors), figsize=(6 * len(executors), 5), sharey=True)
    if len(executors) == 1:
        axes = [axes]

    for ax, executor in zip(axes, executors):
        subset = plot_summary.loc[plot_summary["executor"] == executor]
        workers = sorted(subset["workers"].unique())
        x_positions = list(range(len(workers)))
        bar_width = 0.8 / len(metrics)
        for metric_index, (col, label, color) in enumerate(metrics):
            metric_rows = subset.set_index("workers").reindex(workers)
            offsets = [
                x + (metric_index - (len(metrics) - 1) / 2) * bar_width for x in x_positions
            ]
            ax.bar(
                offsets,
                metric_rows[col].fillna(0.0),
                bar_width,
                color=color,
                edgecolor="#333333",
                linewidth=0.7,
                label=label if ax is axes[0] else None,
            )
        ax.set_title(EXECUTOR_LABELS.get(executor, executor))
        ax.set_xlabel("Workers")
        ax.set_xticks(x_positions)
        ax.set_xticklabels([str(w) for w in workers])
        ax.grid(True, axis="y", alpha=0.3)

    axes[0].set_ylabel("Avg latency per txn (ms)")
    handles, labels = axes[0].get_legend_handles_labels()
    if handles:
        fig.legend(handles, labels, loc="lower center", ncol=len(labels))
    fig.suptitle("Average Per-Txn Execution vs Reexecution Latency")
    fig.tight_layout(rect=[0, 0.06, 1, 0.95])
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def maybe_write_csv(frame: pd.DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(output_path, index=False)


def build_output_paths(output_dir: Path, plot_type: str) -> dict[str, Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    return {
        "summary": output_dir / "summary.csv",
        "comparison": output_dir / "comparison.csv",
        "plot": output_dir / f"{plot_type}.png",
        "exec_plot": output_dir / "exec-speedup-cdf.png",
        "cross_executor_plot": output_dir / "speedup-cdf-cross-executor.png",
        "cross_executor_exec_plot": output_dir / "exec-speedup-cdf-cross-executor.png",
        "latency_plot": output_dir / "latency-breakdown.png",
        "reexec_plot": output_dir / "reexecution-count.png",
        "iops_plot": output_dir / "disk-iops.png",
        "bandwidth_plot": output_dir / "disk-bandwidth.png",
        "cpu_plot": output_dir / "cpu-utilization.png",
        "execution_latency_plot": output_dir / "reexecuted-txn-latency.png",
        "avg_txn_latency_plot": output_dir / "avg-txn-latency.png",
        "avg_speedup_plot": output_dir / "avg-speedup.png",
        "avg_e2e_latency_plot": output_dir / "avg-e2e-latency.png",
    }


def print_frames(summary: pd.DataFrame, comparison: pd.DataFrame) -> None:
    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", 200)

    summary_columns = [
        "file",
        "rows",
        "exec_total_ms",
        "validation_total_ms",
        "commit_total_ms",
        "total_runtime_ms",
        "exec_avg_ms",
        "exec_p95_ms",
        "reexec_total",
        "reexec_avg",
        "reexecution_first_execution_avg_per_txn_ms",
        "reexecution_avg_per_txn_ms",
        "cache_disk_total_iops_avg",
        "cache_disk_total_bandwidth_mib_per_second_avg",
        "cpu_utilization_avg_percent",
    ]
    summary_columns = [column for column in summary_columns if column in summary.columns]
    print(summary.loc[:, summary_columns].to_string(index=False))

    if not comparison.empty:
        print()
        print(
            comparison.loc[
                :,
                [
                    "file",
                    "baseline_file",
                    "runtime_speedup_vs_serial",
                    "exec_speedup_vs_serial",
                    "delta_total_runtime_ns",
                    "delta_exec_total_ns",
                    "delta_reexec_total",
                ],
            ].to_string(index=False)
        )


def main() -> int:
    args = parse_args()
    files = discover_files(args.directory, args.pattern, args.recursive)
    if not files:
        raise FileNotFoundError(
            f"no files matched pattern {args.pattern!r} in directory {args.directory}"
        )

    all_runs = load_benchmarks(
        files,
        warmup_rows=args.warmup_rows,
        ibp_dir=args.ibp_dir if args.voluntary_only else None,
    )
    all_runs = filter_to_delta_runs(all_runs)

    # Restrict the whole analysis to voluntarily-emitted blocks (forced=0 in the
    # IBP metadata). Blocks the packer was forced to cut -- e.g. batch-boundary
    # tail blocks that ran out of transactions -- are excluded.
    if args.voluntary_only:
        if all_runs["voluntary"].isna().all():
            raise ValueError(
                "--voluntary-only was set but no IBP `forced` data could be "
                f"joined (looked under {args.ibp_dir}); cannot resolve "
                "voluntarily-emitted blocks."
            )
        mask = all_runs["voluntary"].fillna(False).astype(bool)
        total = len(all_runs)
        filtered = all_runs.loc[mask]
        # A run whose blocks are ALL force-emitted would vanish from the
        # analysis entirely; fall back to its first block (rows are in
        # execution order) so the run still appears, and say so.
        empty_files = sorted(set(all_runs["file"]) - set(filtered["file"]))
        if empty_files:
            print(
                "WARNING: no voluntarily-emitted blocks in "
                f"{', '.join(empty_files)}; including each run's first block "
                "instead."
            )
            firsts = (
                all_runs[all_runs["file"].isin(empty_files)]
                .groupby("file", sort=False)
                .head(1)
            )
            filtered = pd.concat([filtered, firsts])
        all_runs = filtered.reset_index(drop=True)
        print(
            f"Voluntary-only: dropped {total - len(all_runs)} of {total} blocks "
            "that were force-emitted (forced=1)."
        )
    summary = sort_summary(build_summary(all_runs), args.sort_by)
    comparison = build_comparison(summary)
    if args.output_dir is not None:
        output_paths = build_output_paths(args.output_dir, args.plot_type)
        maybe_write_csv(summary, output_paths["summary"])
        if not comparison.empty:
            maybe_write_csv(comparison, output_paths["comparison"])
        if args.plot_type == "speedup-cdf":
            speedup_frame = build_speedup_frame(all_runs)
            latency_plot_summary = build_latency_plot_summary(summary)
            plot_speedup_cdf_per_executor(
                speedup_frame,
                output_paths["plot"],
                "speedup_vs_serial",
                "CDF of Per-Block Parallel Speedup vs Serial",
                "Speedup vs serial",
            )
            plot_speedup_cdf_per_executor(
                speedup_frame,
                output_paths["exec_plot"],
                "exec_speedup_vs_serial",
                "CDF of Per-Block Execution-Only Speedup vs Serial",
                "Execution-only speedup vs serial",
            )
            plot_speedup_cdf_cross_executor(
                speedup_frame,
                output_paths["cross_executor_plot"],
                "speedup_vs_serial",
                "Cross-Executor CDF of Per-Block Speedup vs Serial",
                "Speedup vs serial",
            )
            plot_speedup_cdf_cross_executor(
                speedup_frame,
                output_paths["cross_executor_exec_plot"],
                "exec_speedup_vs_serial",
                "Cross-Executor CDF of Per-Block Execution-Only Speedup vs Serial",
                "Execution-only speedup vs serial",
            )
            plot_latency_breakdown(latency_plot_summary, output_paths["latency_plot"])
            plot_reexecution_counts(latency_plot_summary, output_paths["reexec_plot"])
            plot_iops(latency_plot_summary, output_paths["iops_plot"])
            plot_bandwidth(latency_plot_summary, output_paths["bandwidth_plot"])
            plot_cpu_utilization(latency_plot_summary, output_paths["cpu_plot"])
            plot_execution_latencies(latency_plot_summary, output_paths["execution_latency_plot"])
            plot_avg_txn_latency(latency_plot_summary, output_paths["avg_txn_latency_plot"])
            plot_avg_speedup(speedup_frame, output_paths["avg_speedup_plot"])
            plot_avg_e2e_latency(speedup_frame, output_paths["avg_e2e_latency_plot"])

    if args.print_table or args.output_dir is None:
        print_frames(summary, comparison)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
