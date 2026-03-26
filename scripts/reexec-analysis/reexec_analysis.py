#!/usr/bin/env python3

"""Analyze benchmark CSV files in a directory and save derived CSV output."""

from __future__ import annotations

import argparse
from pathlib import Path
import pandas as pd

EXPECTED_COLUMNS = [
    "block_number",
    "exec_time_ns",
    "validation_time_ns",
    "commit_time_ns",
    "reexecutes",
]

SORT_COLUMNS = {
    "name": ["file"],
    "runtime": ["total_runtime_ns", "file"],
    "exec": ["exec_total_ns", "file"],
    "reexec": ["reexec_total", "file"],
}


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
        "--summary-out",
        type=Path,
        help="Optional path to write the summary dataframe as CSV.",
    )
    parser.add_argument(
        "--comparison-out",
        type=Path,
        help="Optional path to write the serial-baseline comparison dataframe as CSV.",
    )
    parser.add_argument(
        "--print-table",
        action="store_true",
        help="Print the summary and comparison tables to stdout as well.",
    )
    return parser.parse_args()


def discover_files(directory: Path, pattern: str, recursive: bool) -> list[Path]:
    if not directory.is_dir():
        raise FileNotFoundError(f"directory does not exist: {directory}")

    iterator = directory.rglob(pattern) if recursive else directory.glob(pattern)
    return sorted(path for path in iterator if path.is_file())


def read_benchmark(path: Path) -> pd.DataFrame:
    frame = pd.read_csv(path)
    missing = sorted(set(EXPECTED_COLUMNS) - set(frame.columns))
    if missing:
        missing_str = ", ".join(missing)
        raise ValueError(f"{path} is missing expected columns: {missing_str}")
    if frame.empty:
        raise ValueError(f"{path} has no data rows")

    frame = frame.loc[:, EXPECTED_COLUMNS].copy()
    frame["source_file"] = path.name
    frame["file"] = path.stem
    return frame


def build_summary(files: list[Path]) -> pd.DataFrame:
    records: list[dict[str, float | int | str]] = []

    for path in files:
        frame = read_benchmark(path)
        record = {
            "file": path.stem,
            "source_file": path.name,
            "rows": int(len(frame)),
            "exec_total_ns": int(frame["exec_time_ns"].sum()),
            "validation_total_ns": int(frame["validation_time_ns"].sum()),
            "commit_total_ns": int(frame["commit_time_ns"].sum()),
            "reexec_total": int(frame["reexecutes"].sum()),
            "exec_avg_ns": float(frame["exec_time_ns"].mean()),
            "exec_p50_ns": float(frame["exec_time_ns"].quantile(0.50)),
            "exec_p95_ns": float(frame["exec_time_ns"].quantile(0.95)),
            "exec_max_ns": int(frame["exec_time_ns"].max()),
            "reexec_avg": float(frame["reexecutes"].mean()),
            "reexec_max": int(frame["reexecutes"].max()),
        }
        record["total_runtime_ns"] = (
            record["exec_total_ns"]
            + record["validation_total_ns"]
            + record["commit_total_ns"]
        )
        record["exec_total_ms"] = record["exec_total_ns"] / 1_000_000
        record["validation_total_ms"] = record["validation_total_ns"] / 1_000_000
        record["commit_total_ms"] = record["commit_total_ns"] / 1_000_000
        record["total_runtime_ms"] = record["total_runtime_ns"] / 1_000_000
        record["exec_avg_ms"] = record["exec_avg_ns"] / 1_000_000
        record["exec_p50_ms"] = record["exec_p50_ns"] / 1_000_000
        record["exec_p95_ms"] = record["exec_p95_ns"] / 1_000_000
        record["exec_max_ms"] = record["exec_max_ns"] / 1_000_000
        records.append(record)

    return pd.DataFrame.from_records(records)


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
    comparison["baseline_reexec_total"] = int(baseline["reexec_total"])
    comparison["runtime_speedup_vs_serial"] = (
        baseline["total_runtime_ns"] / comparison["total_runtime_ns"]
    )
    comparison["delta_total_runtime_ns"] = (
        comparison["total_runtime_ns"] - baseline["total_runtime_ns"]
    )
    comparison["delta_reexec_total"] = comparison["reexec_total"] - baseline["reexec_total"]
    return comparison.reset_index(drop=True)


def maybe_write_csv(frame: pd.DataFrame, output_path: Path | None) -> None:
    if output_path is None:
        return

    output_path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(output_path, index=False)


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
    ]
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
                    "delta_total_runtime_ns",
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

    summary = sort_summary(build_summary(files), args.sort_by)
    comparison = build_comparison(summary)

    if args.summary_out is not None:
        maybe_write_csv(summary, args.summary_out)
    if args.comparison_out is not None and not comparison.empty:
        maybe_write_csv(comparison, args.comparison_out)

    if args.print_table or (args.summary_out is None and args.comparison_out is None):
        print_frames(summary, comparison)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
