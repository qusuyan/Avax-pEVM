#!/usr/bin/env python3

"""Compare one microbenchmark executor against another for a numeric metric."""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd


DEFAULT_BASELINE = "deterministic-mvcc"
DEFAULT_CANDIDATE = "deterministic-mvcc-aligned"
DEFAULT_METRIC = "exec_time_us"
DEFAULT_GROUP_COLUMNS = [
    "num_keys",
    "txs_per_block",
    "zipf",
    "op",
    "num_workers",
    "txn_state_type",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Compare a candidate microbenchmark executor against a baseline "
            "executor across matching benchmark configurations."
        )
    )
    parser.add_argument("csv_path", type=Path, help="Input benchmark_results.csv path.")
    parser.add_argument(
        "--baseline",
        default=DEFAULT_BASELINE,
        help=f"Baseline executor_type (default: {DEFAULT_BASELINE}).",
    )
    parser.add_argument(
        "--candidate",
        default=DEFAULT_CANDIDATE,
        help=f"Candidate executor_type (default: {DEFAULT_CANDIDATE}).",
    )
    parser.add_argument(
        "--metric",
        default=DEFAULT_METRIC,
        help=f"Metric column to compare (default: {DEFAULT_METRIC}).",
    )
    parser.add_argument(
        "--group-by",
        nargs="+",
        default=DEFAULT_GROUP_COLUMNS,
        help=(
            "Columns that define matching benchmark configurations "
            f"(default: {' '.join(DEFAULT_GROUP_COLUMNS)})."
        ),
    )
    parser.add_argument(
        "--show-worst",
        type=int,
        default=5,
        help="Number of slowest candidate rows to print (default: 5).",
    )
    parser.add_argument(
        "--show-best",
        type=int,
        default=5,
        help="Number of fastest candidate rows to print (default: 5).",
    )
    return parser.parse_args()


def load_comparison(
    csv_path: Path,
    baseline: str,
    candidate: str,
    metric: str,
    group_by: list[str],
) -> pd.DataFrame:
    frame = pd.read_csv(csv_path)
    required_columns = set(group_by) | {"executor_type", metric}
    missing_columns = sorted(required_columns - set(frame.columns))
    if missing_columns:
        raise ValueError(
            f"{csv_path} is missing required columns: {', '.join(missing_columns)}"
        )

    frame = frame.loc[frame["executor_type"].isin([baseline, candidate])].copy()
    frame[metric] = pd.to_numeric(frame[metric], errors="raise")

    grouped = (
        frame.groupby(group_by + ["executor_type"], dropna=False)[metric]
        .mean()
        .unstack("executor_type")
    )
    if baseline not in grouped.columns:
        raise ValueError(f"No rows found for baseline executor_type={baseline!r}")
    if candidate not in grouped.columns:
        raise ValueError(f"No rows found for candidate executor_type={candidate!r}")

    comparison = grouped[[baseline, candidate]].dropna().reset_index()
    comparison["speedup"] = comparison[baseline] / comparison[candidate]
    comparison["faster_by_pct"] = (comparison["speedup"] - 1.0) * 100.0
    comparison["saved_us"] = comparison[baseline] - comparison[candidate]
    return comparison


def format_summary(
    comparison: pd.DataFrame,
    baseline: str,
    candidate: str,
    metric: str,
) -> str:
    baseline_mean = comparison[baseline].mean()
    candidate_mean = comparison[candidate].mean()
    ratio_of_means = baseline_mean / candidate_mean
    mean_speedup = comparison["speedup"].mean()
    median_speedup = comparison["speedup"].median()
    total_saved_us = comparison["saved_us"].sum()

    return "\n".join(
        [
            f"Matched configurations: {len(comparison)}",
            f"{baseline} mean {metric}: {baseline_mean:.3f}",
            f"{candidate} mean {metric}: {candidate_mean:.3f}",
            (
                f"Ratio of means: {ratio_of_means:.4f}x "
                f"({(ratio_of_means - 1.0) * 100.0:.2f}% faster)"
            ),
            (
                f"Mean per-config speedup: {mean_speedup:.4f}x "
                f"({(mean_speedup - 1.0) * 100.0:.2f}% faster)"
            ),
            (
                f"Median per-config speedup: {median_speedup:.4f}x "
                f"({(median_speedup - 1.0) * 100.0:.2f}% faster)"
            ),
            f"Total saved across matched config means: {total_saved_us:.3f} us",
        ]
    )


def main() -> None:
    args = parse_args()
    comparison = load_comparison(
        args.csv_path,
        args.baseline,
        args.candidate,
        args.metric,
        args.group_by,
    )
    if comparison.empty:
        raise ValueError("No matching configurations found between the two executors")

    print(format_summary(comparison, args.baseline, args.candidate, args.metric))

    display_columns = args.group_by + [
        args.baseline,
        args.candidate,
        "speedup",
        "faster_by_pct",
        "saved_us",
    ]
    if args.show_worst > 0:
        print("\nWorst candidate rows:")
        print(
            comparison.nsmallest(args.show_worst, "speedup")
            .loc[:, display_columns]
            .to_string(index=False)
        )
    if args.show_best > 0:
        print("\nBest candidate rows:")
        print(
            comparison.nlargest(args.show_best, "speedup")
            .loc[:, display_columns]
            .to_string(index=False)
        )


if __name__ == "__main__":
    main()
