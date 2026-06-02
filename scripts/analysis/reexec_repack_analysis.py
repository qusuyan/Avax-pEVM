#!/usr/bin/env python3

"""Macrobenchmark analysis for repacked blocks (paper §5.3).

For every (executor, worker-count) configuration in the repacked-block dataset
this script derives and emits:

  * Per-block latency and throughput summaries (CSV + CDF plots, both
    per-executor panels and a cross-executor overlay at max workers).
  * Aggregate throughput and speedup vs. worker-count line plots, with serial
    drawn as a horizontal reference (Figure 8 in the paper).
  * Reexecution statistics: CDF of the per-block reexecution count, and CDF of
    the ratio (reexecution_time / reexecution_first_execution_time) which
    quantifies the §4 claim that reexecution is faster than first execution
    because the read-version sampling step is skipped.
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
import matplotlib.pyplot as plt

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

# Recognized executors, longest/most-specific names first so the regex
# alternation prefers them. The order is also the canonical plotting order.
EXECUTORS = (
    "sequential-validate",
    "deterministic-prebuilt",
    "deterministic-shared-gas",
    "deterministic",
    "block-stm",
)
PARALLEL_FILE_RE = re.compile(
    r".*\+parallel-(?P<executor>"
    + "|".join(re.escape(name) for name in EXECUTORS)
    + r")-(?P<txn_state>base|delta)-(?P<workers>\d+)$"
)

EXECUTOR_LABELS = {
    "serial": "Serial",
    "sequential-validate": "SeqVal",
    "deterministic-prebuilt": "DetPrebuilt",
    "deterministic-shared-gas": "Det+SharedGas",
    "deterministic": "Det",
    "block-stm": "BlockSTM",
}
EXECUTOR_COLORS = {
    "serial": "#7f7f7f",
    "sequential-validate": "#4c78a8",
    "deterministic-prebuilt": "#e45756",
    "deterministic-shared-gas": "#f58518",
    "deterministic": "#b279a2",
    "block-stm": "#54a24b",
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
        default=Path("data/repacked/analysis"),
        help="Directory to write the summary CSV and distribution plots (default: %(default)s).",
    )
    parser.add_argument(
        "--print-table",
        action="store_true",
        help="Print the per-configuration summary table to stdout.",
    )
    return parser.parse_args()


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


def read_benchmark(path: Path, warmup_rows: int) -> pd.DataFrame:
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

    frame = frame.iloc[warmup_rows:].reset_index(drop=True)

    metadata = parse_metadata(path.stem)
    frame["file"] = path.stem
    frame["executor"] = metadata["executor"]
    frame["txn_state"] = metadata["txn_state"]
    frame["workers"] = metadata["workers"]

    # Per-block latency (ns) and throughput (transactions per second).
    frame["block_latency_ns"] = (
        frame["exec_time_ns"] + frame["validation_time_ns"] + frame["commit_time_ns"]
    )
    frame["block_latency_ms"] = frame["block_latency_ns"] / 1_000_000
    latency_s = frame["block_latency_ns"] / 1_000_000_000
    frame["throughput_tps"] = frame["txns"] / latency_s.where(latency_s > 0)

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


def load_benchmarks(files: list[Path], warmup_rows: int) -> pd.DataFrame:
    frames = [read_benchmark(path, warmup_rows) for path in files]
    return pd.concat(frames, ignore_index=True)


def config_order(all_runs: pd.DataFrame) -> list[tuple[str, int]]:
    """Canonical (executor, workers) ordering for stable plotting/legends."""
    present = all_runs[["executor", "workers"]].drop_duplicates()
    pairs = [tuple(row) for row in present.itertuples(index=False, name=None)]
    return sorted(
        pairs,
        key=lambda p: (
            EXECUTORS.index(p[0]) if p[0] in EXECUTORS else len(EXECUTORS) + (0 if p[0] == "serial" else 1),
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

    ordering = {pair: i for i, pair in enumerate(config_order(all_runs))}
    summary["_order"] = summary.apply(lambda r: ordering.get((r["executor"], r["workers"]), 1e9), axis=1)
    return summary.sort_values("_order").drop(columns="_order").reset_index(drop=True)


def _cdf(values: pd.Series):
    ordered = values.dropna().sort_values().to_numpy()
    if len(ordered) == 0:
        return ordered, ordered
    cdf = pd.Series(range(1, len(ordered) + 1), dtype="float64").to_numpy() / len(ordered)
    return ordered, cdf


def plot_cdf_per_executor(
    all_runs: pd.DataFrame,
    metric: str,
    output_path: Path,
    title: str,
    x_label: str,
    x_clip_quantile: float = 0.99,
    include_serial: bool = True,
) -> None:
    """One CDF panel per executor; one curve per worker count. The serial
    baseline is overlaid in every panel as a single-worker reference (unless
    ``include_serial`` is False)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)

    executors = [e for e in EXECUTORS if e in set(all_runs["executor"].unique())]
    if not executors:
        return
    serial = all_runs.loc[all_runs["executor"] == "serial"]
    workers = sorted(w for w in all_runs["workers"].unique() if w > 0)
    worker_colors = {w: WORKER_COLOR_CYCLE[i % len(WORKER_COLOR_CYCLE)] for i, w in enumerate(workers)}

    # Shared x-limit so panels are visually comparable; clip extreme tail.
    metric_values = all_runs[metric].dropna()
    if metric_values.empty:
        return
    x_right = metric_values.quantile(x_clip_quantile)
    if not np.isfinite(x_right) or x_right <= 0:
        x_right = float(metric_values.max()) or 1.0

    fig, axes = plt.subplots(1, len(executors), figsize=(6 * len(executors), 6), sharey=True)
    if len(executors) == 1:
        axes = [axes]

    for ax, executor in zip(axes, executors):
        subset = all_runs.loc[all_runs["executor"] == executor]
        for workers_value, group in subset.groupby("workers", sort=True):
            xs, cdf = _cdf(group[metric])
            if len(xs) == 0:
                continue
            ax.plot(
                xs, cdf,
                color=worker_colors.get(workers_value, "#888888"),
                linewidth=2,
                label=f"{workers_value}w",
            )
        if include_serial and not serial.empty:
            xs, cdf = _cdf(serial[metric])
            if len(xs) > 0:
                ax.plot(xs, cdf, color="#000000", linestyle="--", linewidth=1.5, label="serial")
        ax.set_title(EXECUTOR_LABELS.get(executor, executor))
        ax.set_xlabel(x_label)
        ax.set_xlim(left=0, right=x_right)
        ax.set_ylim(bottom=0, top=1)
        ax.grid(True, alpha=0.3)
        # Only add a legend if at least one curve was actually drawn -- some
        # panels (e.g. an executor whose reexecution-ratio column is all NaN)
        # may legitimately have nothing to label.
        if ax.get_legend_handles_labels()[0]:
            ax.legend(fontsize=8)

    axes[0].set_ylabel("CDF")
    fig.suptitle(title)
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def plot_cdf_cross_executor(
    all_runs: pd.DataFrame,
    metric: str,
    output_path: Path,
    title: str,
    x_label: str,
    x_clip_quantile: float = 0.99,
) -> None:
    """Single panel cross-comparing executors at their maximum worker count;
    serial overlaid as the baseline."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    if all_runs.empty:
        return

    fig, ax = plt.subplots(figsize=(10, 6))
    for executor in [e for e in EXECUTORS if e in set(all_runs["executor"].unique())]:
        subset = all_runs.loc[all_runs["executor"] == executor]
        max_workers = int(subset["workers"].max())
        group = subset.loc[subset["workers"] == max_workers]
        xs, cdf = _cdf(group[metric])
        if len(xs) == 0:
            continue
        ax.plot(
            xs, cdf,
            color=EXECUTOR_COLORS.get(executor, "#888888"),
            linewidth=2,
            label=f"{EXECUTOR_LABELS.get(executor, executor)} ({max_workers}w)",
        )
    serial = all_runs.loc[all_runs["executor"] == "serial"]
    if not serial.empty:
        xs, cdf = _cdf(serial[metric])
        ax.plot(xs, cdf, color="#000000", linestyle="--", linewidth=1.5, label="Serial")

    ax.set_title(title)
    ax.set_xlabel(x_label)
    ax.set_ylabel("CDF")
    ax.set_xlim(left=0, right=all_runs[metric].quantile(x_clip_quantile))
    ax.set_ylim(bottom=0, top=1)
    ax.grid(True, alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


def aggregate_tps(group: pd.DataFrame) -> float:
    """sum(txns) / sum(block_latency_ns) * 1e9 over the rows in ``group``."""
    total_ns = group["block_latency_ns"].sum()
    if total_ns <= 0:
        return float("nan")
    return float(group["txns"].sum()) / float(total_ns) * 1e9


def plot_throughput_vs_workers(
    all_runs: pd.DataFrame,
    output_path: Path,
    *,
    title: str,
    y_label: str,
    serial_value: float | None,
    value_fn,
) -> None:
    """One line per (parallel) engine; serial drawn as a horizontal dashed
    reference. ``value_fn(per_config_aggregate_tps, serial_tps)`` returns the
    y-axis value for a given config (used to switch between absolute
    throughput and speedup)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    parallel = all_runs.loc[all_runs["executor"] != "serial"]
    if parallel.empty:
        return

    fig, ax = plt.subplots(figsize=(9, 6))
    for executor in [e for e in EXECUTORS if e in set(parallel["executor"].unique())]:
        subset = parallel.loc[parallel["executor"] == executor]
        xs: list[int] = []
        ys: list[float] = []
        for workers_value, group in subset.groupby("workers", sort=True):
            tps = aggregate_tps(group)
            if not np.isfinite(tps):
                continue
            xs.append(int(workers_value))
            ys.append(value_fn(tps, serial_value))
        if not xs:
            continue
        ax.plot(
            xs, ys,
            color=EXECUTOR_COLORS.get(executor, "#888888"),
            marker="o",
            linewidth=2,
            label=EXECUTOR_LABELS.get(executor, executor),
        )

    # Serial reference, if available.
    if serial_value is not None and np.isfinite(serial_value):
        ref = value_fn(serial_value, serial_value)
        ax.axhline(
            ref,
            color=EXECUTOR_COLORS["serial"],
            linestyle="--",
            linewidth=1.5,
            label=f"Serial ({ref:.2f})",
        )

    worker_axis = sorted(int(w) for w in parallel["workers"].unique() if w > 0)
    ax.set_xticks(worker_axis)
    ax.set_xlabel("Worker count")
    ax.set_ylabel(y_label)
    ax.set_title(title)
    ax.grid(True, alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(output_path, dpi=200)
    plt.close(fig)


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


def print_summary(summary: pd.DataFrame) -> None:
    pd.set_option("display.max_columns", None)
    pd.set_option("display.width", 200)
    columns = [
        "executor", "workers", "blocks", "txns_total",
        "latency_ms_mean", "latency_ms_p50", "latency_ms_p95", "latency_ms_p99",
        "tps_mean", "tps_p50", "tps_p95", "tps_p99", "tps_aggregate",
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


def main() -> int:
    args = parse_args()
    if not args.directory.is_dir():
        raise FileNotFoundError(f"directory does not exist: {args.directory}")
    files = sorted(p for p in args.directory.glob(args.pattern) if p.is_file())
    if not files:
        raise FileNotFoundError(
            f"no files matched pattern {args.pattern!r} in directory {args.directory}"
        )

    all_runs = load_benchmarks(files, warmup_rows=args.warmup_rows)
    summary = build_summary(all_runs)
    serial_tps = serial_aggregate_tps(all_runs)

    args.output_dir.mkdir(parents=True, exist_ok=True)
    summary.to_csv(args.output_dir / "latency_throughput_summary.csv", index=False)

    # --- Per-block latency / throughput CDFs (kept from the original script).
    plot_cdf_per_executor(
        all_runs, "block_latency_ms",
        args.output_dir / "block-latency-cdf.png",
        "CDF of Per-Block Latency", "Block latency (ms)",
    )
    plot_cdf_per_executor(
        all_runs, "throughput_tps",
        args.output_dir / "block-throughput-cdf.png",
        "CDF of Per-Block Throughput", "Throughput (tps)",
    )
    plot_cdf_cross_executor(
        all_runs, "block_latency_ms",
        args.output_dir / "block-latency-cdf-cross-executor.png",
        "Cross-Executor CDF of Per-Block Latency (max workers)", "Block latency (ms)",
    )
    plot_cdf_cross_executor(
        all_runs, "throughput_tps",
        args.output_dir / "block-throughput-cdf-cross-executor.png",
        "Cross-Executor CDF of Per-Block Throughput (max workers)", "Throughput (tps)",
    )

    # --- Figure 8: aggregate throughput vs. worker count (and the speedup
    # variant). Serial appears as a horizontal reference.
    plot_throughput_vs_workers(
        all_runs,
        args.output_dir / "throughput-vs-workers.png",
        title="Aggregate throughput vs. worker count",
        y_label="Throughput (tps)",
        serial_value=serial_tps,
        value_fn=lambda tps, _serial: tps,
    )
    plot_throughput_vs_workers(
        all_runs,
        args.output_dir / "speedup-vs-workers.png",
        title="Speedup over serial vs. worker count",
        y_label="Speedup x",
        serial_value=serial_tps,
        value_fn=lambda tps, serial: (tps / serial) if serial else float("nan"),
    )

    # --- Reexecution CDFs. Serial has no reexecutions so we skip it.
    plot_cdf_per_executor(
        all_runs, "reexecutes",
        args.output_dir / "reexecutes-cdf.png",
        "CDF of Per-Block Reexecution Count", "Reexecutions per block",
        include_serial=False,
    )
    plot_cdf_per_executor(
        all_runs, "reexecution_time_ratio",
        args.output_dir / "reexecution-time-ratio-cdf.png",
        "CDF of Reexecution-to-First-Execution Time Ratio",
        "reexecution_time / reexecution_first_execution_time",
        x_clip_quantile=0.99,
        include_serial=False,
    )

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

    print(
        f"Wrote summary + 6 plots and 2 supplementary tables to {args.output_dir}"
    )
    if args.print_table:
        print()
        print_summary(summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
