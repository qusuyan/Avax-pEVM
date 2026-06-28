#!/usr/bin/env python3
"""Overhead analysis for the per-block timing logs in data/overhead/.

Input: one CSV per executor x worker-count produced by coreth's per-block timing
log (CORETH_PER_BLOCK_TIMING_LOG_FILE). File names encode the configuration:

  firewood+parallel-{executor}-delta-{workers}.csv   e.g. ...-block-stm-delta-8.csv
  firewood+serial.csv                                 (the single-threaded baseline)

Each row is one block. It renders these overhead figures into <datadir>/overhead_plots:

  1. resource_cpu / resource_disk_mbs / resource_disk_iops
        CPU and disk resource utilization vs worker count (one line per executor;
        serial drawn as a worker-independent reference line).
  2. first_exec_time
        First-execution time per block vs worker count.
     reexec_speedup
        Re-execution speedup = reexecution_time / first-execution time of the
        re-executed txns (reexecution_first_execution_time), vs worker count. < 1
        means re-execution is faster than the original execution (read-version
        sampling is skipped). deterministic-prebuilt never re-executes, so it is
        omitted.
  3. worker_time_breakdown
        Per-block worker time split into {txn exec, read-set validate, write-set
        commit, re-execution, spin-wait, other}, stacked so the segments sum to
        worker_run_time_ns ("other" = worker_run_time - sum of the five named
        parts). Restricted to deterministic and deterministic-prebuilt (the
        executors whose logs carry the full worker-timing schema).
  4. throughput_cdf
        CDF of per-block execution throughput (txns / exec_time) at a fixed worker
        count (--cdf-workers, default 8), one line per executor plus serial.

Styling (executor labels/colors, grid, dpi) is kept consistent with
scripts/analysis/reexec_repack_analysis.py and repack_sweep_analysis.py.

All aggregates are per-block means over the run, after skipping the first --warmup
blocks. Missing files/columns are skipped, not fatal.

Usage:
  repack_overhead_analysis.py [--datadir DIR] [--outdir DIR] [--format pdf|png]
                              [--warmup N] [--cdf-workers W] [--dry-run]
"""
from __future__ import annotations

import argparse
import csv
import os
import re
import sys

WORKER_COUNTS = [1, 2, 4, 6, 8]

# Executor plotting order. Labels/colors are kept in sync with
# reexec_repack_analysis.py and repack_sweep_analysis.py so an executor reads and
# renders the same across every figure.
EXECUTORS = ["sequential-validate", "block-stm", "deterministic", "deterministic-prebuilt"]
EXECUTOR_LABELS = {
    "serial": "Serial",
    "sequential-validate": "OCC",
    "block-stm": "RapidLane",
    "deterministic": "Deterministic",
    "deterministic-prebuilt": "Deterministic (Prebuilt)",
}
EXECUTOR_COLORS = {
    "serial": "#444444",
    "sequential-validate": "#1f77b4",
    "block-stm": "#2ca02c",
    "deterministic": "#ff7f0e",
    "deterministic-prebuilt": "#d62728",
}
# Per-executor marker, matching EXECUTOR_STYLE in repack_sweep_analysis.py.
EXECUTOR_MARKER = {
    "serial": "o",
    "sequential-validate": "s",
    "block-stm": "^",
    "deterministic": "D",
    "deterministic-prebuilt": "v",
}

# Worker-time breakdown is only meaningful for the executors whose logs carry the
# full worker-timing schema (worker_run_time_ns / worker_spin_wait_time_ns).
BREAKDOWN_EXECUTORS = ["deterministic", "deterministic-prebuilt"]
# (column, label); "other" (worker_run - sum) is appended at render time. Order is
# bottom-to-top stacking order.
BREAKDOWN = [
    ("first_execution_time_ns", "Txn exec"),
    ("readset_validation_time_ns", "Read-set validate"),
    ("write_set_commit_time_ns", "Write-set commit"),
    ("reexecution_time_ns", "Re-execution"),
    ("worker_spin_wait_time_ns", "Spin-wait"),
]
BREAKDOWN_OTHER = "Other"
BREAKDOWN_COLORS = {
    "Txn exec": "#4c78a8",
    "Read-set validate": "#72b7b2",
    "Write-set commit": "#54a24b",
    "Re-execution": "#eeca3b",
    "Spin-wait": "#e45756",
    "Other": "#b0b0b0",
}

# Columns the aggregator needs (sum-of-column / count = per-block mean).
SUM_COLS = [
    "txns", "exec_time_ns",
    "first_execution_time_ns", "reexecution_time_ns", "reexecution_first_execution_time_ns",
    "readset_validation_time_ns", "write_set_commit_time_ns",
    "worker_spin_wait_time_ns", "worker_run_time_ns",
    "cache_disk_read_bytes_per_second", "cache_disk_write_bytes_per_second",
    "cache_disk_read_iops", "cache_disk_write_iops",
    "cpu_utilization_percent",
]

NS_PER_MS = 1e6
NS_PER_S = 1e9
BYTES_PER_MB = 1e6

FNAME_PARALLEL = re.compile(r"^firewood\+parallel-(.+)-delta-(\d+)\.csv$")
FNAME_SERIAL = "firewood+serial.csv"


def parse_config(fname):
    """(executor, workers) for a data file; workers is None for serial. None if not
    a recognized overhead CSV."""
    if fname == FNAME_SERIAL:
        return ("serial", None)
    m = FNAME_PARALLEL.match(fname)
    return (m.group(1), int(m.group(2))) if m else None


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def load_file(path, warmup):
    """Stream one per-block CSV: skip the first `warmup` rows, accumulate column sums
    for per-block means, and collect each block's execution throughput
    (txns / exec_time, tx/s). Returns (means, throughput_list) or None if empty."""
    sums = {c: 0.0 for c in SUM_COLS}
    n = 0
    tput = []
    with open(path, newline="") as fh:
        reader = csv.reader(fh)
        try:
            header = next(reader)
        except StopIteration:
            return None
        idx = {name: i for i, name in enumerate(header)}
        present = [c for c in SUM_COLS if c in idx]
        ti, ei = idx.get("txns"), idx.get("exec_time_ns")
        for row_no, row in enumerate(reader):
            if row_no < warmup or len(row) < len(header):
                continue
            for c in present:
                v = _f(row[idx[c]])
                if v is not None:
                    sums[c] += v
            n += 1
            if ti is not None and ei is not None:
                t, e = _f(row[ti]), _f(row[ei])
                if t is not None and e is not None and e > 0:
                    tput.append(t / (e / NS_PER_S))
    if n == 0:
        return None
    means = {c: (sums[c] / n if c in present else None) for c in SUM_COLS}
    means["_blocks"] = n
    return means, tput


def discover(datadir, warmup):
    """Load every recognized overhead CSV. Returns (agg, tput) keyed by
    (executor, workers)."""
    agg, tput = {}, {}
    for fname in sorted(os.listdir(datadir)):
        cfg = parse_config(fname)
        if cfg is None:
            continue
        loaded = load_file(os.path.join(datadir, fname), warmup)
        if loaded is None:
            continue
        agg[cfg], tput[cfg] = loaded
    return agg, tput


def warn(msg):
    print("WARNING: " + msg, file=sys.stderr)


# --- matplotlib (lazy so --dry-run needs no matplotlib) ----------------------


def _plt():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams["font.size"] = "8"
    plt.rcParams["lines.markersize"] = 4
    plt.rcParams["axes.linewidth"] = 0.6
    plt.rcParams["xtick.major.size"] = 2
    plt.rcParams["ytick.major.size"] = 2
    plt.rcParams["xtick.major.width"] = 0.6
    plt.rcParams["ytick.major.width"] = 0.6
    plt.rcParams["xtick.major.pad"] = 2
    plt.rcParams["ytick.major.pad"] = 2
    plt.rcParams["legend.frameon"] = False
    plt.rcParams["legend.labelspacing"] = 0.5
    plt.rcParams["legend.columnspacing"] = 1.5
    plt.rcParams["legend.handlelength"] = 1.4
    plt.rcParams["legend.handletextpad"] = 0.5
    plt.rcParams["legend.labelspacing"] = 0.2
    return plt


def save(fig, outdir, name, fmt):
    path = os.path.join(outdir, f"{name}.{fmt}")
    fig.savefig(path, dpi=130)
    return path


# --- data gathering for the vs-workers line figures -------------------------
#
# NOTE: each fig_* below renders its OWN plot so every visualization parameter
# (figsize, axis limits, legend, markers, ...) can be tuned per figure. The only
# shared code here gathers data (_collect) and prints it for --dry-run (_dump) --
# neither does any rendering.


def _collect(agg, value_fn, include_serial=True):
    """Gather per-executor (xs, ys) over worker count plus the serial value.
    value_fn(means) -> float or None (None drops that point). Returns
    (series: {executor: (xs, ys)}, serial_value or None)."""
    series = {}
    for ex in EXECUTORS:
        xs, ys = [], []
        for w in WORKER_COUNTS:
            m = agg.get((ex, w))
            if m is None:
                continue
            v = value_fn(m)
            if v is None:
                continue
            xs.append(w)
            ys.append(v)
        if xs:
            series[ex] = (xs, ys)
    serial_v = value_fn(agg[("serial", None)]) if include_serial and ("serial", None) in agg else None
    return series, serial_v


def _dump(name, series, serial_v):
    """Text dump of a collected series for --dry-run."""
    print(f"\n[{name}]  (x = workers)")
    for ex in EXECUTORS:
        if ex in series:
            xs, ys = series[ex]
            print(f"    {EXECUTOR_LABELS[ex]:24} " + ", ".join(f"{x}:{y:.3g}" for x, y in zip(xs, ys)))
    if serial_v is not None:
        print(f"    {'Serial (ref)':24} {serial_v:.3g}")
    return [name]


# --- figure 1: resource utilization (one self-contained function each) -------


def disk_mbs(m):
    r, w = m.get("cache_disk_read_bytes_per_second"), m.get("cache_disk_write_bytes_per_second")
    return None if r is None or w is None else (r + w) / BYTES_PER_MB


def disk_iops(m):
    r, w = m.get("cache_disk_read_iops"), m.get("cache_disk_write_iops")
    return None if r is None or w is None else (r + w) / 1000


def fig_resource_cpu(agg, outdir, fmt, dry):
    series, serial_v = _collect(agg, lambda m: m.get("cpu_utilization_percent"))
    if not series and serial_v is None:
        return []
    if dry:
        return _dump("resource_cpu", series, serial_v)
    plt = _plt()
    fig, ax = plt.subplots(figsize=(3.5, 2))
    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", linewidth=1.8, markersize=6, label=EXECUTOR_LABELS[ex])
    if serial_v is not None:
        ax.axhline(serial_v, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   linewidth=1.8, label=EXECUTOR_LABELS["serial"])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Number of Workers", labelpad=0)
    ax.set_ylabel("CPU Utilization (%)")
    ax.set_ylim(bottom=0, top=700)
    ax.legend()
    fig.tight_layout()
    p = save(fig, outdir, "resource_cpu", fmt)
    plt.close(fig)
    return [p]


def fig_resource_disk_mbs(agg, outdir, fmt, dry):
    series, serial_v = _collect(agg, disk_mbs)
    if not series and serial_v is None:
        return []
    if dry:
        return _dump("resource_disk_mbs", series, serial_v)
    plt = _plt()
    fig, ax = plt.subplots(figsize=(3.5, 2))
    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", linewidth=1.8, markersize=6, label=EXECUTOR_LABELS[ex])
    if serial_v is not None:
        ax.axhline(serial_v, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   linewidth=1.8, label=EXECUTOR_LABELS["serial"])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Number of Workers", labelpad=0)
    ax.set_ylabel("Disk Bandwidth (MB/s)")
    ax.set_ylim(bottom=0)
    ax.legend()
    fig.tight_layout()
    p = save(fig, outdir, "resource_disk_mbs", fmt)
    plt.close(fig)
    return [p]


def fig_resource_disk_iops(agg, outdir, fmt, dry):
    series, serial_v = _collect(agg, disk_iops)
    if not series and serial_v is None:
        return []
    if dry:
        return _dump("resource_disk_iops", series, serial_v)
    plt = _plt()
    fig, ax = plt.subplots(figsize=(3.5, 2))
    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", linewidth=1.8, markersize=6, label=EXECUTOR_LABELS[ex])
    if serial_v is not None:
        ax.axhline(serial_v, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   linewidth=1.8, label=EXECUTOR_LABELS["serial"])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Number of Workers", labelpad=0)
    ax.set_ylabel("Disk IOPS (k op/s)")
    ax.set_ylim(bottom=0)
    ax.legend()
    fig.tight_layout()
    p = save(fig, outdir, "resource_disk_iops", fmt)
    plt.close(fig)
    return [p]


# --- figure 2: first-exec time and reexec speedup ----------------------------


def first_exec_us_per_tx(m):
    """Per-txn first-execution time (us). first_execution_time_ns is the per-block
    SUM over txns (the counter is incremented once per tx; see state_processor.go),
    so divide by the txn count to get the per-tx cost."""
    fe, tx = m.get("first_execution_time_ns"), m.get("txns")
    if fe is None or tx is None or tx <= 0:
        return None
    return fe / tx / 1e3  # ns/txn -> us/txn


def fig_first_exec_time(agg, outdir, fmt, dry):
    series, serial_v = _collect(agg, first_exec_us_per_tx)
    if not series and serial_v is None:
        return []
    if dry:
        return _dump("first_exec_time", series, serial_v)
    plt = _plt()
    fig, ax = plt.subplots(figsize=(3.5, 2))
    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", linewidth=1.8, markersize=6, label=EXECUTOR_LABELS[ex])
    if serial_v is not None:
        ax.axhline(serial_v, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   linewidth=1.8, label=EXECUTOR_LABELS["serial"])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Number of Workers", labelpad=0)
    ax.set_ylabel("Txn Exec Time (us)", labelpad=1)
    ax.set_ylim(bottom=0, top=290)
    ax.legend()
    fig.tight_layout()
    p = save(fig, outdir, "first_exec_time", fmt)
    plt.close(fig)
    return [p]


def reexec_speedup(m):
    """First-execution time of the re-executed txns / their reexecution_time, so
    > 1 means re-execution is faster than the original execution. None when nothing
    re-executed (reexecution_time 0)."""
    first, re = m.get("reexecution_first_execution_time_ns"), m.get("reexecution_time_ns")
    if first is None or re is None or re <= 0:
        return None
    return first / re


def fig_reexec_speedup(agg, outdir, fmt, dry):
    # No serial reference (serial never re-executes); det-prebuilt is dropped
    # automatically (its reexecution_time is 0 -> value_fn returns None).
    series, serial_v = _collect(agg, reexec_speedup, include_serial=False)
    if not series:
        return []
    if dry:
        return _dump("reexec_speedup", series, serial_v)
    plt = _plt()
    fig, ax = plt.subplots(figsize=(3.5, 2))
    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", linewidth=1.8, markersize=6, label=EXECUTOR_LABELS[ex])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Number of Workers", labelpad=0)
    ax.set_ylabel("Reexec Speedup (x)")
    ax.set_ylim(bottom=0)
    ax.legend()
    fig.tight_layout()
    p = save(fig, outdir, "reexec_speedup", fmt)
    plt.close(fig)
    return [p]


# --- figure 3: worker time breakdown (deterministic + prebuilt) --------------


def grouped_positions(n_groups, n_per_group, width=0.8):
    bw = width / n_per_group
    return [[g - width / 2 + bw / 2 + j * bw for j in range(n_per_group)] for g in range(n_groups)], bw


def fig_worker_breakdown(agg, outdir, fmt, dry):
    required = [col for col, _ in BREAKDOWN] + ["worker_run_time_ns"]
    labels = [lab for _, lab in BREAKDOWN] + [BREAKDOWN_OTHER]
    skipped = []
    data = {}
    for ex in BREAKDOWN_EXECUTORS:
        rows = []
        for w in WORKER_COUNTS:
            m = agg.get((ex, w))
            if m is None:
                continue
            if any(m.get(c) is None for c in required):
                skipped.append(f"{ex}/w{w}")
                continue
            parts = {lab: m[col] for col, lab in BREAKDOWN}
            run = m["worker_run_time_ns"]
            other = run - sum(parts.values())
            if other < -1e-6 * max(run, 1):
                warn(f"worker_time_breakdown: {ex}/w{w} named parts exceed worker_run_time "
                     f"by {-other / NS_PER_MS:.1f}ms; 'other' clamped to 0.")
            parts[BREAKDOWN_OTHER] = max(0.0, other)
            rows.append((w, {lab: parts[lab] / NS_PER_MS for lab in labels}))
        if rows:
            data[ex] = rows
    execs = [ex for ex in BREAKDOWN_EXECUTORS if ex in data]
    if skipped:
        warn("worker_time_breakdown: skipped configs lacking the full worker-timing "
             "schema: " + ", ".join(skipped))
    if not execs:
        return []

    if dry:
        print("\n[worker_time_breakdown] mean ms/block, segments sum to worker_run_time")
        for ex in execs:
            for w, parts in data[ex]:
                seg = " ".join(f"{lab.split()[0]}={parts[lab]:.0f}" for lab in labels)
                print(f"    {EXECUTOR_LABELS[ex]:24} w{w}: {seg}  (run={sum(parts.values()):.0f})")
        return ["worker_time_breakdown"]

    plt = _plt()
    fig, ax = plt.subplots(figsize=(4.5, 2.4))
    pos, bw = grouped_positions(len(execs), len(WORKER_COUNTS))
    legend_done = False
    tick_x, tick_lab = [], []
    for gi, ex in enumerate(execs):
        for w, parts in data[ex]:
            x = pos[gi][WORKER_COUNTS.index(w)]
            tick_x.append(x)
            tick_lab.append(str(w))
            bottom = 0.0
            for lab in labels:
                ax.bar(x, parts[lab], bw, bottom=bottom, color=BREAKDOWN_COLORS[lab],
                       label=lab if not legend_done else None)
                bottom += parts[lab]
            legend_done = True
    ax.set_xticks(tick_x)
    ax.set_xticklabels(tick_lab)
    # Executor group labels under the worker ticks.
    for gi, ex in enumerate(execs):
        ax.text(gi, -0.1, EXECUTOR_LABELS[ex], transform=ax.get_xaxis_transform(),
                ha="center", va="top")
    ax.set_ylabel("Worker Time (ms)")
    ax.set_ylim(bottom=0)
    ax.legend(ncol=2)
    fig.tight_layout()
    p = save(fig, outdir, "worker_time_breakdown", fmt)
    plt.close(fig)
    return [p]


# --- figure 4: throughput CDF ------------------------------------------------


def fig_throughput_cdf(tput, outdir, fmt, dry, cdf_workers):
    series = {}
    for ex in EXECUTORS:
        vals = tput.get((ex, cdf_workers))
        if vals:
            series[ex] = sorted(vals)
    if tput.get(("serial", None)):
        series["serial"] = sorted(tput[("serial", None)])
    if not series:
        return []

    if dry:
        print(f"\n[throughput_cdf] per-block tx/s at w{cdf_workers} (n, p50, p90)")
        for ex, v in series.items():
            n = len(v)
            print(f"    {EXECUTOR_LABELS[ex]:24} n={n} p50={v[n // 2]:.0f} p90={v[min(n - 1, int(0.9 * n))]:.0f}")
        return ["throughput_cdf"]

    plt = _plt()
    fig, ax = plt.subplots(figsize=(3.5, 2))
    order = EXECUTORS + ["serial"]
    for ex in order:
        if ex not in series:
            continue
        v = [x/1000 for x in series[ex]]
        n = len(v)
        ys = [(i + 1) / n for i in range(n)]
        style = "--" if ex == "serial" else "-"
        ax.plot(v, ys, color=EXECUTOR_COLORS[ex], linewidth=1.8, linestyle=style,
                label=EXECUTOR_LABELS[ex])
    ax.set_xlabel(f"Throughput (ktps)", labelpad=0)
    ax.set_ylabel("CDF")
    ax.set_ylim(0, 1)
    ax.set_xlim(left=0)
    ax.legend()
    fig.tight_layout()
    p = save(fig, outdir, "throughput_cdf", fmt)
    plt.close(fig)
    return [p]


def main():
    repo = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    default_datadir = os.path.join(os.path.dirname(repo), "data", "overhead")
    ap = argparse.ArgumentParser(description="repack overhead analysis")
    ap.add_argument("--datadir", default=default_datadir, help="dir of per-block CSVs (default: %(default)s)")
    ap.add_argument("--outdir", default=None, help="output dir (default: <datadir>/overhead_plots)")
    ap.add_argument("--format", choices=["pdf", "png"], default="png")
    ap.add_argument("--warmup", type=int, default=100, help="skip the first N blocks per file (default: 100)")
    ap.add_argument("--cdf-workers", type=int, default=8, help="worker count for the throughput CDF (default: 8)")
    ap.add_argument("--dry-run", action="store_true", help="print aggregates instead of rendering")
    args = ap.parse_args()

    if not os.path.isdir(args.datadir):
        sys.exit(f"datadir not found: {args.datadir}")
    outdir = args.outdir or os.path.join(args.datadir, "overhead_plots")

    agg, tput = discover(args.datadir, args.warmup)
    if not agg:
        sys.exit(f"no recognized overhead CSVs in {args.datadir}")
    configs = ", ".join(f"{ex}{'' if w is None else '/w' + str(w)}"
                        for ex, w in sorted(agg, key=lambda c: (c[0], c[1] or 0)))
    print(f"loaded {len(agg)} configs ({configs})")

    if not args.dry_run:
        os.makedirs(outdir, exist_ok=True)
        print(f"rendering {args.format.upper()} -> {outdir}")

    made = []
    made += fig_resource_cpu(agg, outdir, args.format, args.dry_run)
    made += fig_resource_disk_mbs(agg, outdir, args.format, args.dry_run)
    made += fig_resource_disk_iops(agg, outdir, args.format, args.dry_run)
    made += fig_first_exec_time(agg, outdir, args.format, args.dry_run)
    made += fig_reexec_speedup(agg, outdir, args.format, args.dry_run)
    made += fig_worker_breakdown(agg, outdir, args.format, args.dry_run)
    made += fig_throughput_cdf(tput, outdir, args.format, args.dry_run, args.cdf_workers)
    print(f"\n{'(dry-run) ' if args.dry_run else ''}{len(made)} figures.")


if __name__ == "__main__":
    main()
