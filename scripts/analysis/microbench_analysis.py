#!/usr/bin/env python3

"""Generate microbenchmark comparison plots from benchmark result CSV files."""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt


EXPECTED_COLUMNS = [
    "num_keys",
    "txs_per_block",
    "zipf",
    "op",
    "latency_ns_per_op",
    "exec_time_ms",
    "validate_time_ms",
    "commit_time_ms",
    "reexec",
]
OPTIONAL_TIMING_COLUMNS = [
    "first_execution_time_ms",
    "reexecution_time_ms",
    "reexecution_first_exec_time_ms",
    "first_execution_finish_time_ms",
    "reader_time_ms",
    "parallel_reader_time_ms",
]

PRIMARY_METRIC_COLUMN = "exec_time_ms"
DEFAULT_INPUT = Path("tests/microbench/benchmark_results.csv")
DEFAULT_OUTPUT_DIR = Path("tests/microbench/analysis")
ZIPF_BASELINE_TXS_PER_BLOCK = 200
TXS_BASELINE_ZIPF = 1.0
OP_ORDER = ["read", "write", "rw"]
TXN_STATE_TYPES = ["base", "delta"]
PLOTTED_EXECUTOR_TYPES = ["sequential", "sequential-validate"]
COLOR_CYCLE = [
    "#1f77b4",
    "#ff7f0e",
    "#2ca02c",
    "#d62728",
    "#8c564b",
    "#e377c2",
    "#7f7f7f",
    "#bcbd22",
    "#17becf",
    "#9467bd",
    "#2f4b7c",
]
MARKERS = ["o", "s", "^", "D", "v", "P", "X", "*", "<", ">", "h"]
FONT_SIZES = {
    "title": 22,
    "axis_label": 18,
    "tick_label": 16,
    "legend": 16,
    "legend_title": 17,
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Plot microbenchmark latency comparisons across zipfian skew and "
            "transactions-per-block sweeps."
        )
    )
    parser.add_argument(
        "csv_path",
        nargs="?",
        type=Path,
        default=DEFAULT_INPUT,
        help=f"Input benchmark CSV path (default: {DEFAULT_INPUT}).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Directory for generated plots and summaries (default: {DEFAULT_OUTPUT_DIR}).",
    )
    return parser.parse_args()


def load_results(csv_path: Path) -> pd.DataFrame:
    frame = pd.read_csv(csv_path)
    missing = sorted(set(EXPECTED_COLUMNS) - set(frame.columns))
    if missing:
        missing_str = ", ".join(missing)
        raise ValueError(f"{csv_path} is missing expected columns: {missing_str}")

    if "num_workers" not in frame.columns:
        if "executor_type" not in frame.columns:
            raise ValueError(
                f"{csv_path} must include either num_workers or executor_type columns"
            )
        frame["num_workers"] = frame["executor_type"].apply(
            lambda executor_type: 0 if executor_type == "sequential" else 1
        )
    if "executor_type" not in frame.columns:
        frame["executor_type"] = frame["num_workers"].apply(
            lambda workers: "sequential" if int(workers) == 0 else "sequential-validate"
        )
    if "txn_state_type" not in frame.columns:
        frame["txn_state_type"] = ""

    retained_columns = (
        EXPECTED_COLUMNS
        + ["executor_type", "num_workers", "txn_state_type"]
        + [column for column in OPTIONAL_TIMING_COLUMNS if column in frame.columns]
    )
    frame = frame.loc[:, retained_columns].copy()
    frame["num_keys"] = frame["num_keys"].astype(int)
    frame["txs_per_block"] = frame["txs_per_block"].astype(int)
    frame["zipf"] = frame["zipf"].astype(float)
    frame["num_workers"] = frame["num_workers"].astype(int)
    frame["executor_type"] = frame["executor_type"].fillna("")
    frame["txn_state_type"] = frame["txn_state_type"].fillna("")
    frame["executor"] = frame.apply(format_executor, axis=1)
    if {
        "reexecution_first_exec_time_ms",
        "reexecution_time_ms",
    }.issubset(frame.columns):
        frame["reexecution_speedup_vs_first_execution"] = (
            frame["reexecution_first_exec_time_ms"] / frame["reexecution_time_ms"]
        )
        invalid_speedup = (
            frame["reexecution_time_ms"].isna()
            | (frame["reexecution_time_ms"] <= 0)
            | frame["reexecution_first_exec_time_ms"].isna()
        )
        frame.loc[invalid_speedup, "reexecution_speedup_vs_first_execution"] = pd.NA
    return frame


def format_executor(row: pd.Series) -> str:
    workers = int(row["num_workers"])
    txn_state_type = str(row["txn_state_type"]).strip()
    if workers == 0:
        return "serial"
    return f"w{workers}-{txn_state_type}"


def aggregate_results(frame: pd.DataFrame) -> pd.DataFrame:
    aggregations: dict[str, tuple[str, str]] = {
        "samples": (PRIMARY_METRIC_COLUMN, "size"),
        "exec_time_ms_std": (PRIMARY_METRIC_COLUMN, "std"),
        "exec_time_ms_mean": ("exec_time_ms", "mean"),
        "validate_time_ms_mean": ("validate_time_ms", "mean"),
        "commit_time_ms_mean": ("commit_time_ms", "mean"),
        "reexec_std": ("reexec", "std"),
        "reexec_mean": ("reexec", "mean"),
    }
    for column in OPTIONAL_TIMING_COLUMNS:
        if column in frame.columns:
            aggregations[f"{column}_std"] = (column, "std")
            aggregations[f"{column}_mean"] = (column, "mean")
    if "reexecution_speedup_vs_first_execution" in frame.columns:
        aggregations["reexecution_speedup_vs_first_execution_std"] = (
            "reexecution_speedup_vs_first_execution",
            "std",
        )
        aggregations["reexecution_speedup_vs_first_execution_mean"] = (
            "reexecution_speedup_vs_first_execution",
            "mean",
        )

    grouped = frame.groupby(
        [
            "num_keys",
            "txs_per_block",
            "zipf",
            "op",
            "executor_type",
            "num_workers",
            "txn_state_type",
            "executor",
        ],
        as_index=False,
    ).agg(**aggregations)

    std_columns = [column for column in grouped.columns if column.endswith("_std")]
    for column in std_columns:
        grouped[column] = grouped[column].fillna(0.0)
    return grouped


def executor_sort_key(executor: str) -> tuple[int, int, str]:
    if executor == "serial":
        return (0, 0, "")
    worker_str, txn_state_type = executor.split("-", 1)
    return (1, int(worker_str[1:]), txn_state_type)


def legend_label(executor: str) -> str:
    if executor == "serial":
        return "serial"

    worker_str, _ = executor.split("-", 1)
    worker_count = int(worker_str[1:])
    worker_suffix = "worker" if worker_count == 1 else "workers"
    return f"{worker_count} {worker_suffix}"


def executor_style(executor: str) -> tuple[str, str]:
    if executor == "serial":
        return ("#444444", "o")

    worker_str, txn_state_type = executor.split("-", 1)
    worker_count = int(worker_str[1:])
    color = COLOR_CYCLE[(worker_count - 1) % len(COLOR_CYCLE)]

    txn_state_markers = {
        "base": "s",
        "delta": "^",
    }
    marker = txn_state_markers.get(txn_state_type, MARKERS[(worker_count - 1) % len(MARKERS)])
    return (color, marker)


def make_plot(
    subset: pd.DataFrame,
    x_column: str,
    y_column: str,
    y_std_column: str,
    x_label: str,
    y_label: str,
    title: str,
    output_path: Path,
) -> None:
    if subset.empty:
        return

    fig, ax = plt.subplots(figsize=(10, 4.8))
    executors = sorted(subset["executor"].unique(), key=executor_sort_key)

    for index, executor in enumerate(executors):
        executor_rows = subset.loc[subset["executor"] == executor].sort_values(x_column)
        color, marker = executor_style(executor)
        ax.plot(
            executor_rows[x_column],
            executor_rows[y_column],
            label=legend_label(executor),
            color=color,
            marker=marker,
            linewidth=2,
            markersize=6,
        )
        ax.fill_between(
            executor_rows[x_column],
            executor_rows[y_column] - executor_rows[y_std_column],
            executor_rows[y_column] + executor_rows[y_std_column],
            color=color,
            alpha=0.12,
        )

    ax.set_title(title, fontsize=FONT_SIZES["title"])
    ax.set_xlabel(x_label, fontsize=FONT_SIZES["axis_label"])
    ax.set_ylabel(y_label, fontsize=FONT_SIZES["axis_label"])
    ax.tick_params(axis="both", labelsize=FONT_SIZES["tick_label"])
    ax.set_ylim(bottom=0)
    ax.grid(True, linestyle="--", linewidth=0.5, alpha=0.5)
    ax.legend(
        title="Workers",
        ncol=2,
        fontsize=FONT_SIZES["legend"],
        title_fontsize=FONT_SIZES["legend_title"],
    )
    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def generate_plots(aggregated: pd.DataFrame, output_dir: Path) -> list[Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    created: list[Path] = []
    plot_data = aggregated.loc[aggregated["executor_type"].isin(PLOTTED_EXECUTOR_TYPES)]

    num_keys_values = sorted(plot_data["num_keys"].unique())
    op_values = [op for op in OP_ORDER if op in set(plot_data["op"].unique())]

    for num_keys in num_keys_values:
        for op in op_values:
            for txn_state_type in TXN_STATE_TYPES:
                zipf_subset = plot_data.loc[
                    (plot_data["num_keys"] == num_keys)
                    & (plot_data["op"] == op)
                    & (plot_data["txs_per_block"] == ZIPF_BASELINE_TXS_PER_BLOCK)
                    & (
                        (plot_data["txn_state_type"] == txn_state_type)
                        | (plot_data["num_workers"] == 0)
                    )
                ]
                if not zipf_subset.empty:
                    exec_zipf_plot = (
                        output_dir
                        / f"op_{op}_keys_{num_keys}_{txn_state_type}_exec_time_zipf_sweep_tpb_200.png"
                    )
                    make_plot(
                        subset=zipf_subset,
                        x_column="zipf",
                        y_column="exec_time_ms_mean",
                        y_std_column="exec_time_ms_std",
                        x_label="Zipfian value",
                        y_label="Execution time (ms)",
                        title=f"{op} | {num_keys} keys | {txn_state_type} | 200 txns/block",
                        output_path=exec_zipf_plot,
                    )
                    created.append(exec_zipf_plot)

                    reexec_zipf_plot = (
                        output_dir
                        / f"op_{op}_keys_{num_keys}_{txn_state_type}_reexec_zipf_sweep_tpb_200.png"
                    )
                    make_plot(
                        subset=zipf_subset,
                        x_column="zipf",
                        y_column="reexec_mean",
                        y_std_column="reexec_std",
                        x_label="Zipfian value",
                        y_label="Reexecutions",
                        title=(
                            f"{op} | {num_keys} keys | {txn_state_type} | 200 txns/block | reexec"
                        ),
                        output_path=reexec_zipf_plot,
                    )
                    created.append(reexec_zipf_plot)

                    if "reexecution_speedup_vs_first_execution_mean" in zipf_subset.columns:
                        reexec_speedup_zipf_plot = (
                            output_dir
                            / f"op_{op}_keys_{num_keys}_{txn_state_type}_reexec_speedup_zipf_sweep_tpb_200.png"
                        )
                        make_plot(
                            subset=zipf_subset.loc[
                                zipf_subset["reexecution_speedup_vs_first_execution_mean"].notna()
                            ],
                            x_column="zipf",
                            y_column="reexecution_speedup_vs_first_execution_mean",
                            y_std_column="reexecution_speedup_vs_first_execution_std",
                            x_label="Zipfian value",
                            y_label="Reexecution speedup vs first execution (x)",
                            title=(
                                f"{op} | {num_keys} keys | {txn_state_type} | 200 txns/block | reexec speedup"
                            ),
                            output_path=reexec_speedup_zipf_plot,
                        )
                        created.append(reexec_speedup_zipf_plot)

                txs_subset = plot_data.loc[
                    (plot_data["num_keys"] == num_keys)
                    & (plot_data["op"] == op)
                    & (plot_data["zipf"] == TXS_BASELINE_ZIPF)
                    & (
                        (plot_data["txn_state_type"] == txn_state_type)
                        | (plot_data["num_workers"] == 0)
                    )
                ]
                if not txs_subset.empty:
                    exec_txs_plot = (
                        output_dir
                        / f"op_{op}_keys_{num_keys}_{txn_state_type}_exec_time_txs_per_block_sweep_zipf_1_0.png"
                    )
                    make_plot(
                        subset=txs_subset,
                        x_column="txs_per_block",
                        y_column="exec_time_ms_mean",
                        y_std_column="exec_time_ms_std",
                        x_label="Transactions per block",
                        y_label="Execution time (ms)",
                        title=f"{op} | {num_keys} keys | {txn_state_type} | zipf=1.0",
                        output_path=exec_txs_plot,
                    )
                    created.append(exec_txs_plot)

                    reexec_txs_plot = (
                        output_dir
                        / f"op_{op}_keys_{num_keys}_{txn_state_type}_reexec_txs_per_block_sweep_zipf_1_0.png"
                    )
                    make_plot(
                        subset=txs_subset,
                        x_column="txs_per_block",
                        y_column="reexec_mean",
                        y_std_column="reexec_std",
                        x_label="Transactions per block",
                        y_label="Reexecutions",
                        title=f"{op} | {num_keys} keys | {txn_state_type} | zipf=1.0 | reexec",
                        output_path=reexec_txs_plot,
                    )
                    created.append(reexec_txs_plot)

                    if "reexecution_speedup_vs_first_execution_mean" in txs_subset.columns:
                        reexec_speedup_txs_plot = (
                            output_dir
                            / f"op_{op}_keys_{num_keys}_{txn_state_type}_reexec_speedup_txs_per_block_sweep_zipf_1_0.png"
                        )
                        make_plot(
                            subset=txs_subset.loc[
                                txs_subset["reexecution_speedup_vs_first_execution_mean"].notna()
                            ],
                            x_column="txs_per_block",
                            y_column="reexecution_speedup_vs_first_execution_mean",
                            y_std_column="reexecution_speedup_vs_first_execution_std",
                            x_label="Transactions per block",
                            y_label="Reexecution speedup vs first execution (x)",
                            title=(
                                f"{op} | {num_keys} keys | {txn_state_type} | zipf=1.0 | reexec speedup"
                            ),
                            output_path=reexec_speedup_txs_plot,
                        )
                        created.append(reexec_speedup_txs_plot)

    return created


def write_summaries(aggregated: pd.DataFrame, output_dir: Path) -> list[Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    created: list[Path] = []

    full_summary_path = output_dir / "microbench_summary.csv"
    aggregated.sort_values(
        [
            "num_keys",
            "op",
            "txs_per_block",
            "zipf",
            "executor_type",
            "num_workers",
            "txn_state_type",
        ]
    ).to_csv(full_summary_path, index=False)
    created.append(full_summary_path)

    zipf_summary = aggregated.loc[
        aggregated["txs_per_block"] == ZIPF_BASELINE_TXS_PER_BLOCK
    ].sort_values(
        ["num_keys", "op", "zipf", "executor_type", "num_workers", "txn_state_type"]
    )
    zipf_summary_path = output_dir / "microbench_zipf_sweep_summary.csv"
    zipf_summary.to_csv(zipf_summary_path, index=False)
    created.append(zipf_summary_path)

    txs_summary = aggregated.loc[
        aggregated["zipf"] == TXS_BASELINE_ZIPF
    ].sort_values(
        ["num_keys", "op", "txs_per_block", "executor_type", "num_workers", "txn_state_type"]
    )
    txs_summary_path = output_dir / "microbench_txs_per_block_summary.csv"
    txs_summary.to_csv(txs_summary_path, index=False)
    created.append(txs_summary_path)

    return created


def main() -> None:
    args = parse_args()
    aggregated = aggregate_results(load_results(args.csv_path))
    summary_paths = write_summaries(aggregated, args.output_dir)
    plot_paths = generate_plots(aggregated, args.output_dir)

    print(f"Wrote {len(summary_paths)} summary files and {len(plot_paths)} plots to {args.output_dir}")
    for path in summary_paths + plot_paths:
        print(path)


if __name__ == "__main__":
    main()
