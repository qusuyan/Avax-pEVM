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

PARALLEL_FILE_RE = re.compile(
    r".*\+parallel-sequential-validate-(?P<txn_state>base|delta)-(?P<workers>\d+)$"
)
LINE_STYLES = {
    "base": "-",
    "delta": "--",
}
COLOR_CYCLE = [
    "#1f77b4",
    "#ff7f0e",
    "#2ca02c",
    "#d62728",
    "#9467bd",
    "#8c564b",
]
WARMUP_ROWS = 1000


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
    return parser.parse_args()


def discover_files(directory: Path, pattern: str, recursive: bool) -> list[Path]:
    if not directory.is_dir():
        raise FileNotFoundError(f"directory does not exist: {directory}")

    iterator = directory.rglob(pattern) if recursive else directory.glob(pattern)
    return sorted(path for path in iterator if path.is_file())


def read_benchmark(path: Path) -> pd.DataFrame:
    frame = pd.read_csv(path)
    frame = frame.rename(columns=COLUMN_ALIASES)
    missing = sorted(set(EXPECTED_COLUMNS) - set(frame.columns))
    if missing:
        missing_str = ", ".join(missing)
        raise ValueError(f"{path} is missing expected columns: {missing_str}")
    if len(frame) <= WARMUP_ROWS:
        raise ValueError(f"{path} has {len(frame)} rows, not enough after skipping warmup rows")

    frame = frame.iloc[WARMUP_ROWS:].reset_index(drop=True)
    for column in OPTIONAL_COLUMNS:
        if column not in frame.columns:
            frame[column] = pd.NA

    frame = frame.loc[:, EXPECTED_COLUMNS + OPTIONAL_COLUMNS].copy()
    frame["source_file"] = path.name
    frame["file"] = path.stem
    frame["total_runtime_ns"] = (
        frame["exec_time_ns"] + frame["validation_time_ns"] + frame["commit_time_ns"]
    )
    return frame


def load_benchmarks(files: list[Path]) -> pd.DataFrame:
    frames = [read_benchmark(path) for path in files]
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


def parse_parallel_metadata(file_name: str) -> dict[str, object] | None:
    match = PARALLEL_FILE_RE.match(file_name)
    if match is None:
        return None

    return {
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
        baseline_rows["txn_state"] = "serial"
        baseline_rows["workers"] = 1
        frames.append(baseline_rows)

    return pd.concat(frames, ignore_index=True).sort_values(
        ["workers", "txn_state"]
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


def plot_speedup_cdf(
    speedup_frame: pd.DataFrame,
    output_path: Path,
    speedup_column: str,
    title: str,
    x_label: str,
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    workers = sorted(speedup_frame["workers"].unique())
    colors = {worker: COLOR_CYCLE[idx % len(COLOR_CYCLE)] for idx, worker in enumerate(workers)}

    fig, ax = plt.subplots(figsize=(10, 6))
    grouped = speedup_frame.groupby(["workers", "txn_state"], sort=True)
    for (workers_value, txn_state), group in grouped:
        speedups = group[speedup_column].sort_values().to_numpy()
        cdf = pd.Series(range(1, len(speedups) + 1), dtype="float64") / len(speedups)
        ax.plot(
            speedups,
            cdf,
            color=colors[workers_value],
            linestyle=LINE_STYLES.get(txn_state, "-."),
            linewidth=2,
            label=f"{txn_state} / {workers_value} workers",
        )

    ax.axvline(1.0, color="#444444", linestyle=":", linewidth=1.5)
    ax.set_title(title)
    ax.set_xlabel(x_label)
    ax.set_ylabel("CDF")
    ax.set_xlim(left=0, right=10)
    ax.set_ylim(bottom=0, top=1)
    ax.grid(True, alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_latency_breakdown(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    workers = sorted(parallel_summary["workers"].unique())
    txn_states = [
        state for state in ("serial", "base", "delta") if state in set(parallel_summary["txn_state"])
    ]
    bar_width = 0.35
    x_positions = list(range(len(workers)))

    fig, ax = plt.subplots(figsize=(11, 6))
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
    state_hatches = {
        "serial": "",
        "base": "//",
        "delta": "..",
    }

    for state_index, txn_state in enumerate(txn_states):
        state_rows = (
            parallel_summary.loc[parallel_summary["txn_state"] == txn_state]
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
                label=(
                    f"{component_labels[component]} ({txn_state})"
                    if state_index == 0
                    else None
                ),
            )
            bottoms = bottoms + values

    ax.set_title("Average Latency Breakdown by Worker Count")
    ax.set_xlabel("Workers")
    ax.set_ylabel("Average latency per block (ms)")
    ax.set_xticks(x_positions)
    ax.set_xticklabels([str(worker) for worker in workers])
    ax.grid(True, axis="y", alpha=0.3)

    component_handles = [
        plt.Rectangle((0, 0), 1, 1, color=component_colors[key], label=component_labels[key])
        for key in (
            "first_execution_finish_avg_ms",
            "reexecution_phase_avg_ms",
            "validation_avg_ms",
            "commit_avg_ms",
        )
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
        for state in txn_states
    ]
    legend = ax.legend(handles=component_handles + state_handles, ncol=2)
    ax.add_artist(legend)

    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_reexecution_counts(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    plot_summary = parallel_summary.loc[parallel_summary["txn_state"] != "serial"].copy()
    if plot_summary.empty:
        raise ValueError("no parallel benchmark summaries available for reexecution plot")

    workers = sorted(plot_summary["workers"].unique())
    txn_states = [state for state in ("base", "delta") if state in set(plot_summary["txn_state"])]
    bar_width = 0.35
    x_positions = list(range(len(workers)))
    colors = {
        "base": "#4c78a8",
        "delta": "#f58518",
    }

    fig, ax = plt.subplots(figsize=(10, 6))
    for state_index, txn_state in enumerate(txn_states):
        state_rows = (
            plot_summary.loc[plot_summary["txn_state"] == txn_state]
            .set_index("workers")
            .reindex(workers)
        )
        offsets = [
            x + (state_index - (len(txn_states) - 1) / 2) * bar_width for x in x_positions
        ]
        values = state_rows["reexec_avg"].fillna(0.0)
        ax.bar(
            offsets,
            values,
            bar_width,
            color=colors.get(txn_state, "#888888"),
            edgecolor="#333333",
            linewidth=0.7,
            label=txn_state,
        )

    ax.set_title("Average Reexecution Count by Worker Count")
    ax.set_xlabel("Workers")
    ax.set_ylabel("Average reexecutions per block")
    ax.set_xticks(x_positions)
    ax.set_xticklabels([str(worker) for worker in workers])
    ax.grid(True, axis="y", alpha=0.3)

    txns_per_block = (
        plot_summary["txns_total"] / plot_summary["rows"]
    ).dropna()
    if not txns_per_block.empty:
        avg_txns_per_block = txns_per_block.mean()
    else:
        avg_txns_per_block = 0.0

    ax.axhline(
        avg_txns_per_block,
        color="#000000",
        linewidth=2,
        label="avg txns per block",
    )

    ax.legend()

    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_iops(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    plot_summary = parallel_summary.loc[
        parallel_summary["cache_disk_total_iops_avg"].notna()
    ].copy()
    if plot_summary.empty:
        return

    workers = sorted(plot_summary["workers"].unique())
    txn_states = [
        state for state in ("serial", "base", "delta") if state in set(plot_summary["txn_state"])
    ]
    bar_width = 0.25
    x_positions = list(range(len(workers)))
    component_colors = {
        "cache_disk_read_iops_avg": "#4c78a8",
        "cache_disk_write_iops_avg": "#f58518",
    }
    component_labels = {
        "cache_disk_read_iops_avg": "Read IOPS",
        "cache_disk_write_iops_avg": "Write IOPS",
    }
    state_hatches = {
        "serial": "",
        "base": "//",
        "delta": "..",
    }

    fig, ax = plt.subplots(figsize=(11, 6))
    for state_index, txn_state in enumerate(txn_states):
        state_rows = (
            plot_summary.loc[plot_summary["txn_state"] == txn_state]
            .set_index("workers")
            .reindex(workers)
        )
        offsets = [
            x + (state_index - (len(txn_states) - 1) / 2) * bar_width for x in x_positions
        ]
        bottoms = pd.Series(0.0, index=workers)

        for component in ("cache_disk_read_iops_avg", "cache_disk_write_iops_avg"):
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

    ax.set_title("Average Disk IOPS by Worker Count")
    ax.set_xlabel("Workers")
    ax.set_ylabel("Average IOPS")
    ax.set_xticks(x_positions)
    ax.set_xticklabels([str(worker) for worker in workers])
    ax.grid(True, axis="y", alpha=0.3)

    component_handles = [
        plt.Rectangle((0, 0), 1, 1, color=component_colors[key], label=component_labels[key])
        for key in ("cache_disk_read_iops_avg", "cache_disk_write_iops_avg")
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
        for state in txn_states
    ]
    legend = ax.legend(handles=component_handles + state_handles, ncol=2)
    ax.add_artist(legend)

    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_bandwidth(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    plot_summary = parallel_summary.loc[
        parallel_summary["cache_disk_total_bandwidth_mib_per_second_avg"].notna()
    ].copy()
    if plot_summary.empty:
        return

    workers = sorted(plot_summary["workers"].unique())
    txn_states = [
        state for state in ("serial", "base", "delta") if state in set(plot_summary["txn_state"])
    ]
    bar_width = 0.25
    x_positions = list(range(len(workers)))
    component_colors = {
        "cache_disk_read_bandwidth_mib_per_second_avg": "#4c78a8",
        "cache_disk_write_bandwidth_mib_per_second_avg": "#f58518",
    }
    component_labels = {
        "cache_disk_read_bandwidth_mib_per_second_avg": "Read bandwidth",
        "cache_disk_write_bandwidth_mib_per_second_avg": "Write bandwidth",
    }
    state_hatches = {
        "serial": "",
        "base": "//",
        "delta": "..",
    }

    fig, ax = plt.subplots(figsize=(11, 6))
    for state_index, txn_state in enumerate(txn_states):
        state_rows = (
            plot_summary.loc[plot_summary["txn_state"] == txn_state]
            .set_index("workers")
            .reindex(workers)
        )
        offsets = [
            x + (state_index - (len(txn_states) - 1) / 2) * bar_width for x in x_positions
        ]
        bottoms = pd.Series(0.0, index=workers)

        for component in (
            "cache_disk_read_bandwidth_mib_per_second_avg",
            "cache_disk_write_bandwidth_mib_per_second_avg",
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

    ax.set_title("Average Disk Bandwidth by Worker Count")
    ax.set_xlabel("Workers")
    ax.set_ylabel("Average bandwidth (MiB/s)")
    ax.set_xticks(x_positions)
    ax.set_xticklabels([str(worker) for worker in workers])
    ax.grid(True, axis="y", alpha=0.3)

    component_handles = [
        plt.Rectangle((0, 0), 1, 1, color=component_colors[key], label=component_labels[key])
        for key in (
            "cache_disk_read_bandwidth_mib_per_second_avg",
            "cache_disk_write_bandwidth_mib_per_second_avg",
        )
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
        for state in txn_states
    ]
    legend = ax.legend(handles=component_handles + state_handles, ncol=2)
    ax.add_artist(legend)

    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_cpu_utilization(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    plot_summary = parallel_summary.loc[
        parallel_summary["cpu_utilization_avg_percent"].notna()
    ].copy()
    if plot_summary.empty:
        return

    workers = sorted(plot_summary["workers"].unique())
    txn_states = [
        state for state in ("serial", "base", "delta") if state in set(plot_summary["txn_state"])
    ]
    bar_width = 0.25
    x_positions = list(range(len(workers)))
    colors = {
        "serial": "#7f7f7f",
        "base": "#4c78a8",
        "delta": "#f58518",
    }
    hatches = {
        "serial": "",
        "base": "//",
        "delta": "..",
    }

    fig, ax = plt.subplots(figsize=(10, 6))
    for state_index, txn_state in enumerate(txn_states):
        state_rows = (
            plot_summary.loc[plot_summary["txn_state"] == txn_state]
            .set_index("workers")
            .reindex(workers)
        )
        offsets = [
            x + (state_index - (len(txn_states) - 1) / 2) * bar_width for x in x_positions
        ]
        values = state_rows["cpu_utilization_avg_percent"].fillna(0.0)
        ax.bar(
            offsets,
            values,
            bar_width,
            color=colors.get(txn_state, "#888888"),
            hatch=hatches.get(txn_state, ""),
            edgecolor="#333333",
            linewidth=0.7,
            label="serial" if txn_state == "serial" else txn_state,
        )

    ax.set_title("Average CPU Utilization by Worker Count")
    ax.set_xlabel("Workers")
    ax.set_ylabel("Average CPU utilization (%)")
    ax.set_xticks(x_positions)
    ax.set_xticklabels([str(worker) for worker in workers])
    ax.grid(True, axis="y", alpha=0.3)
    ax.legend()

    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_execution_latencies(parallel_summary: pd.DataFrame, output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)

    plot_summary = parallel_summary.loc[
        parallel_summary["reexecution_first_execution_avg_per_txn_ms"].notna()
        | parallel_summary["reexecution_speedup_vs_first_execution"].notna()
    ].copy()
    if plot_summary.empty:
        return

    workers = sorted(plot_summary["workers"].unique())
    txn_states = [
        state for state in ("serial", "base", "delta") if state in set(plot_summary["txn_state"])
    ]
    bar_width = 0.25
    x_positions = list(range(len(workers)))
    colors = {
        "serial": "#7f7f7f",
        "base": "#4c78a8",
        "delta": "#f58518",
    }
    hatches = {
        "serial": "",
        "base": "//",
        "delta": "..",
    }
    metrics = [
        (
            "reexecution_first_execution_avg_per_txn_ms",
            "Average first execution latency of reexecuted txns (ms)",
        ),
        (
            "reexecution_speedup_vs_first_execution",
            "Reexecution speedup vs first execution (x)",
        ),
    ]

    fig, axes = plt.subplots(1, 2, figsize=(14, 6), sharex=True)
    for ax, (metric_column, title) in zip(axes, metrics):
        metric_rows = plot_summary.loc[plot_summary[metric_column].notna()].copy()
        if metric_rows.empty:
            ax.set_visible(False)
            continue

        for state_index, txn_state in enumerate(txn_states):
            state_rows = (
                metric_rows.loc[metric_rows["txn_state"] == txn_state]
                .set_index("workers")
                .reindex(workers)
            )
            offsets = [
                x + (state_index - (len(txn_states) - 1) / 2) * bar_width for x in x_positions
            ]
            values = state_rows[metric_column].fillna(0.0)
            ax.bar(
                offsets,
                values,
                bar_width,
                color=colors.get(txn_state, "#888888"),
                hatch=hatches.get(txn_state, ""),
                edgecolor="#333333",
                linewidth=0.7,
                label="serial" if txn_state == "serial" else txn_state,
            )

        ax.set_title(title)
        ax.set_xlabel("Workers")
        if metric_column.endswith("_ms"):
            ax.set_ylabel("Latency (ms)")
        else:
            ax.set_ylabel("Speedup (x)")
            ax.axhline(1.0, color="#444444", linestyle=":", linewidth=1.5)
        ax.set_xticks(x_positions)
        ax.set_xticklabels([str(worker) for worker in workers])
        ax.grid(True, axis="y", alpha=0.3)

    handles, labels = axes[0].get_legend_handles_labels()
    if handles:
        axes[0].legend(handles, labels)

    fig.tight_layout()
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
        "latency_plot": output_dir / "latency-breakdown.png",
        "reexec_plot": output_dir / "reexecution-count.png",
        "iops_plot": output_dir / "disk-iops.png",
        "bandwidth_plot": output_dir / "disk-bandwidth.png",
        "cpu_plot": output_dir / "cpu-utilization.png",
        "execution_latency_plot": output_dir / "reexecuted-txn-latency.png",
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

    all_runs = load_benchmarks(files)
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
            plot_speedup_cdf(
                speedup_frame,
                output_paths["plot"],
                "speedup_vs_serial",
                "CDF of Per-Block Parallel Speedup vs Serial",
                "Speedup vs serial",
            )
            plot_speedup_cdf(
                speedup_frame,
                output_paths["exec_plot"],
                "exec_speedup_vs_serial",
                "CDF of Per-Block Execution-Only Speedup vs Serial",
                "Execution-only speedup vs serial",
            )
            plot_latency_breakdown(latency_plot_summary, output_paths["latency_plot"])
            plot_reexecution_counts(latency_plot_summary, output_paths["reexec_plot"])
            plot_iops(latency_plot_summary, output_paths["iops_plot"])
            plot_bandwidth(latency_plot_summary, output_paths["bandwidth_plot"])
            plot_cpu_utilization(latency_plot_summary, output_paths["cpu_plot"])
            plot_execution_latencies(latency_plot_summary, output_paths["execution_latency_plot"])

    if args.print_table or args.output_dir is None:
        print_frames(summary, comparison)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
