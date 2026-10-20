#!/usr/bin/env python3
"""Sweep-plot analysis for the repack microbenchmark CSV (repack_zipf_sweep.csv,
produced by parse_repack_sweep.py from BenchmarkRepackEndToEndMicrobench output).

It renders four sweeps x two comparison sets x the metrics below:

Sweeps
  workers_sweep_zipf1.0  : x = worker count {1..16}, zipf fixed at 1.0
  workers_sweep_zipf1.25 : x = worker count {1..16}, zipf fixed at 1.25
  workers_sweep_zipf1.5  : x = worker count {1..16}, zipf fixed at 1.5
  zipf_sweep_w8          : x = zipf {0..2.0},        workers fixed at 8
  zipf_sweep_w16         : x = zipf {0..2.0},        workers fixed at 16
(A sweep position with no CSV row is simply skipped, so a partially populated
grid renders with the points it has.)

Comparison sets: serial / sequential-validate / block-stm are always drawn from
seqfill; the deterministic executors (deterministic, deterministic-prebuilt,
deterministic-block-stm) are drawn from one per-worker packing per set
  setA_det_cwlazyopen : deterministic executors on cwlazyopen
  setB_det_cwfoldwaw  : deterministic executors on cwfoldwaw

Metrics (one plot each)
  txnsPerSecExec, MgasPerSecExec, cpuUtilPct,
  diskMBs   (= diskReadMBs   + diskWriteMBs,   aggregated read+write),
  diskIOPS  (= diskReadIOPS  + diskWriteIOPS,  aggregated read+write),
  txsPerBlock (the benchmark's own per-block tx count; reported column, not derived),
  ibpAvg, ibpGasAvg, ibpTimeAvg
    ibpAvg     = tx count / longest RAW dependency chain (unweighted hops).
    ibpGasAvg  = total block gas / gas along the max-gas dependency chain.
    ibpTimeAvg = total block exec time / time along the max-time dependency chain.
    The three "longest chains" differ because the per-node weight differs; the gas
    and time variants reveal whether the parallelizable txns are the cheap ones.
    IBP is a property of the packed block, not the executor, and only two distinct
    blocks exist: the IBP plots therefore show just sequential-validate and
    deterministic, relabeled "block-level gas limit" and "per-worker gas limit"
    after their block-building mechanism (the other executors reuse one of these).

serial is single-threaded, so it ignores the worker axis: in the workers sweep it
uses its w=1 value; in the zipf sweep it is taken from its w=1 row at each zipf (the
fixed workers=8 filter does not apply to it). Because serial is worker- and
conflict-independent, it is drawn as a single markerless horizontal reference line
spanning the whole plot, at the mean of its sampled values (one value in the workers
sweep; a near-flat baseline in the zipf sweep).

SAFETY CHECK: cpuUtilPct/diskMBs/diskIOPS come from coreth's own per-block
timing/resource log (graft/coreth/core/blockchain.go; sampled via gopsutil), which
runRepackExecution enables and averages over the benchmark blocks. The columns are
present whenever coreth could sample them; if absent (older CSV, or a platform where
gopsutil can't read the device counters) this script SKIPS those plots rather than
crashing. cpuUtilPct is coreth's process CPU percent — 100% ≈ one core, so parallel
executors exceed 100%. Note: for this microbench (in-memory chain DB + page-cached
Firewood state) coreth measures ~0 device I/O during execution, so the disk plots are
near-flat; cpuUtilPct is the meaningful hardware metric here.

Usage
  repack_sweep_analysis.py [--csv PATH] [--outdir DIR] [--format pdf|png] [--dry-run]

Output goes to <outdir>/<sweep>__<set>/<metric>.<ext>. Rendering uses matplotlib;
--format pdf (default) emits vector PDF, --format png emits raster PNG. --dry-run
prints the series instead of rendering.
"""
from __future__ import annotations

import argparse
import csv
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker

# -- matplotlib style ------------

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
plt.rcParams["legend.labelspacing"] = 0.5
plt.rcParams["legend.columnspacing"] = 1.5
plt.rcParams["legend.handlelength"] = 1.4
plt.rcParams["legend.handletextpad"] = 0.5
plt.rcParams["legend.labelspacing"] = 0.2
plt.rcParams['axes.spines.top'] = False
plt.rcParams['axes.spines.right'] = False

# --- experiment layout -------------------------------------------------------

EXECUTOR_ORDER = [
    "serial",
    "sequential-validate",
    "block-stm",
    "deterministic",
    "deterministic-prebuilt",
    "deterministic-block-stm",
    "informed",
]

# Legend display name per executor (defaults to the executor key). sequential-validate
# is optimistic-concurrency-control validation, shown as "occ" in the figures.
EXECUTOR_LABELS = {
    "serial": "Serial",
    "sequential-validate": "OCC",
    "block-stm": "RapidLane",
    "deterministic": "Deterministic",
    "deterministic-prebuilt": "Deterministic (Prebuilt)",
    "deterministic-block-stm": "Deterministic (RapidLane)",
    "informed": "Informed",
}

# (line color, marker) per executor, kept identical across every plot (and in sync
# with EXECUTOR_COLORS/EXECUTOR_MARKERS in reexec_repack_analysis.py).
EXECUTOR_STYLE = {
    "serial": ("#444444", "o"),
    "sequential-validate": ("#1f77b4", "s"),
    "block-stm": ("#2ca02c", "^"),
    "deterministic": ("#ff7f0e", "D"),
    "deterministic-prebuilt": ("#d62728", "v"),
    "deterministic-block-stm": ("#9467bd", "X"),
    "informed": ("#8c564b", "P"),
}

# Each set maps executor -> the packing policy it is drawn from. serial /
# sequential-validate / block-stm always replay seqfill blocks; the two sets
# differ only in which per-worker packing the deterministic executors use.
SETS = {
    "setA_det_cwlazyopen": {
        "serial": "seqfill",
        "sequential-validate": "seqfill",
        "block-stm": "seqfill",
        "deterministic": "cwlazyopen",
        "deterministic-prebuilt": "cwlazyopen",
        "deterministic-block-stm": "cwlazyopen",
        "informed": "seqfill",
    },
    "setB_det_cwfoldwaw": {
        "serial": "seqfill",
        "sequential-validate": "seqfill",
        "block-stm": "seqfill",
        "deterministic": "cwfoldwaw",
        "deterministic-prebuilt": "cwfoldwaw",
        "deterministic-block-stm": "cwfoldwaw",
        "informed": "seqfill",
    },
}
SET_TITLE = {
    "setA_det_cwlazyopen": "seqfill: serial/seq-val/block-stm; cwlazyopen: deterministic[-prebuilt]",
    "setB_det_cwfoldwaw": "seqfill: serial/seq-val/block-stm; cwfoldwaw: deterministic[-prebuilt]",
}

# axis: which column varies; fix: (column, value) held constant.
WORKER_XVALS = [1, 2, 4, 6, 8, 10, 12, 14, 16]
SWEEPS = {
    "workers_sweep_zipf1.0": {
        "axis": "workers",
        "fix": ("zipf", 1.0),
        "xvals": WORKER_XVALS,
        "xlabel": "Workers",
    },
    "workers_sweep_zipf1.25": {
        "axis": "workers",
        "fix": ("zipf", 1.25),
        "xvals": WORKER_XVALS,
        "xlabel": "Workers",
    },
    "workers_sweep_zipf1.5": {
        "axis": "workers",
        "fix": ("zipf", 1.5),
        "xvals": WORKER_XVALS,
        "xlabel": "Workers",
    },
    "zipf_sweep_w8": {
        "axis": "zipf",
        "fix": ("workers", 8),
        "xvals": [0.0, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75, 2.0],
        "xlabel": "Zipf",
    },
    "zipf_sweep_w16": {
        "axis": "zipf",
        "fix": ("workers", 16),
        "xvals": [0.0, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75, 2.0],
        "xlabel": "Zipf",
    },
}

# (key, source column(s), y-axis label). A tuple source is summed (read+write).
METRICS = [
    ("txnsPerSecExec", "txnsPerSecExec", "Throughput (ktps)"),
    ("MgasPerSecExec", "MgasPerSecExec", "Mgas / s (exec time)"),
    # Total re-executions (summed across workers). Executor-dependent — optimistic
    # executors re-run on conflict, schedule-driven ones (deterministic-prebuilt) do
    # not — so it is plotted per-executor, not per-packing.
    ("reexec", "reexec", "Re-execution count (x10^3)"),
    ("cpuUtilPct", "cpuUtilPct", "CPU Utilization (%)"),
    ("diskMBs", ("diskReadMBs", "diskWriteMBs"), "disk MB/s (read+write)"),
    ("diskIOPS", ("diskReadIOPS", "diskWriteIOPS"), "disk IOPS (read+write)"),
    # ("ibpAvg", "ibpAvg", "intra-block parallelism (avg)"),
    ("ibpGasAvg", "ibpGasAvg", "IBP"),
    # ("ibpTimeAvg", "ibpTimeAvg", "IBP weighted by exec time (avg)"),
    # Average txns actually included per block, counted directly from the emitted
    # blocks by the benchmark (totalBenchmarkTxs / numBenchmarkBlocks) and reported as
    # the txsPerBlock column. NOTE: this is NOT (txnsFed - txnsDropped)/blocks —
    # txnsFed/txnsDropped count the whole-run feed (warm-up + every window), so that
    # ratio is far larger than a block holds; the column is the true per-block content.
    # Like IBP it depends only on the packing, so it is plotted per-packing.
    ("txsPerBlock", "txsPerBlock", "Avg Txns / Block"),
]
HARDWARE_KEYS = {"cpuUtilPct", "diskMBs", "diskIOPS"}

# Per-metric multiplier applied to the raw CSV value before plotting (and in --dry-run).
# txnsPerSecExec is reported in txn/s but plotted as ktps (Throughput (ktps)), so /1000.
METRIC_SCALE = {"txnsPerSecExec": 1e-3, "reexec": 1e-3}

# IBP is a property of the packed block (i.e. the packing policy), not the executor: a
# block built with a given packing has the same IBP regardless of which executor runs it.
# So IBP plots show one line per *packing* used in the set, labeled by its block-building
# mechanism. Each packing renders in its own fixed (color, marker) from PACKING_STYLE,
# deliberately DISJOINT from EXECUTOR_STYLE so a packing-policy line can never be
# mistaken for an executor line. A set that never uses a packing (e.g. cwfoldwaw
# everywhere) simply omits that line rather than mislabeling another packing's data.
IBP_KEYS = {"ibpAvg", "ibpGasAvg", "ibpTimeAvg"}
IBP_KEYS = {"ibpGasAvg"}
IBP_PACKINGS = [
    # (packing, representative executor for data lookup, legend label). The two
    # per-worker packings share one label and style: only one of them appears in
    # any given set, and either way the line is "the per-worker policy" of that
    # set (the set name in the output path says which).
    ("seqfill", "sequential-validate", "Block-level Gas Limit"),
    ("cwlazyopen", "deterministic-prebuilt", "Per-worker Gas Limit"),
    ("cwfoldwaw", "deterministic-prebuilt", "Per-worker Gas Limit"),
]
# (line color, marker) per packing policy, kept in sync with POLICY_STYLE in
# repack_ibp_analysis.py so a policy reads the same across the synthetic-sweep and
# production-trace IBP figures.
PACKING_STYLE = {
    "seqfill": ("tab:cyan", "X"),       # Block-level Gas Limit
    "cwlazyopen": ("tab:brown", "p"),   # Per-worker Gas Limit (cw-lazyopen)
    "cwfoldwaw": ("tab:brown", "p"),    # Per-worker Gas Limit (cw-foldwaw)
}
# Metrics that are a property of the packed block (not the executor), so plotted as one
# line per packing via IBP_PACKINGS. IBP_KEYS additionally get the IBP axis styling
# (log/0-4 range, "# workers" reference line); avgTxnsPerBlock uses a normal linear axis.
PACKING_METRICS = IBP_KEYS | {"txsPerBlock"}

# --- data helpers ------------------------------------------------------------


def num(s):
    if s is None or s == "":
        return None
    try:
        return float(s)
    except ValueError:
        return None


def close(a, b, tol=1e-6):
    return a is not None and b is not None and abs(a - b) <= tol


def metric_value(row, col):
    """Numeric value of a metric for a row. A tuple column is summed (read+write,
    e.g. diskReadMBs + diskWriteMBs); a plain string is read straight from the column.
    Any missing component makes the whole value missing."""
    if isinstance(col, tuple):
        parts = [num(row.get(c)) for c in col]
        if any(p is None for p in parts):
            return None
        return sum(parts)
    return num(row.get(col))


def _metric_cols(col):
    return col if isinstance(col, tuple) else (col,)


def metric_available(header, col):
    return all(c in header for c in _metric_cols(col))


def find_row(rows, executor, packing, axis, fix_val, x):
    """The row for one (executor, packing) at sweep position x. serial ignores the
    worker axis (always w=1); see module docstring."""
    if executor == "serial":
        z, w = (fix_val, 1) if axis == "workers" else (x, 1)
    else:
        z, w = (fix_val, x) if axis == "workers" else (x, fix_val)
    for r in rows:
        if r["executor"] != executor or r["packing"] != packing:
            continue
        if close(num(r["zipf"]), z) and close(num(r["workers"]), w):
            return r
    return None


def series(rows, executor, packing, sweep, col):
    axis = sweep["axis"]
    fix_val = sweep["fix"][1]
    xs, ys = [], []
    for x in sweep["xvals"]:
        r = find_row(rows, executor, packing, axis, fix_val, x)
        if r is None:
            continue
        v = metric_value(r, col)
        if v is None:
            continue
        xs.append(x)
        ys.append(v)
    return xs, ys


# --- rendering ---------------------------------------------------------------


# --- data collectors (pure; no matplotlib) ----------------------------------


def _executor_lines(rows, sweep, mix, col, scale):
    """[(executor, packing, xs, ys, label)] for a per-executor metric: one line per
    executor, drawn from the packing the set assigns it."""
    plotted = []
    for e in EXECUTOR_ORDER:
        pk = mix[e]
        xs, ys = series(rows, e, pk, sweep, col)
        if xs:
            if scale != 1.0:
                ys = [y * scale for y in ys]
            plotted.append((e, pk, xs, ys, EXECUTOR_LABELS.get(e, e)))
    return plotted


def _packing_lines(rows, sweep, mix, col, scale):
    """[(packing, packing, xs, ys, label)] for a per-packing metric (IBP,
    txsPerBlock): one line per packing used in the set. The data is read via the
    packing's representative executor (see IBP_PACKINGS), but the line is styled by
    the packing itself (PACKING_STYLE) so packing lines never look like executor
    lines."""
    used = {mix[e] for e in EXECUTOR_ORDER}
    plotted = []
    for packing, rep, label in IBP_PACKINGS:
        if packing not in used:
            continue
        xs, ys = series(rows, rep, packing, sweep, col)
        if xs:
            if scale != 1.0:
                ys = [y * scale for y in ys]
            plotted.append((packing, packing, xs, ys, label))
    return plotted


# --- per-metric drawing (one self-contained function each) -------------------
#
# Each draw_* renders ONE metric so its figsize / axis limits / scale / legend can
# be tuned independently. They take the already-collected `plotted` series plus the
# sweep and a y-label, and write to out_path (extension sets pdf vs png). The
# per-executor metrics share the same baseline layout by repetition (not a shared
# renderer) so editing one never affects the others. _line() is only the mechanical
# "plot these series" step; everything tunable (limits, scale, ticks) is inline.


def _line(ax, plotted, styles=None):
    """Plot each collected series: a marked line per executor/packing, with serial
    (if present) drawn as a markerless horizontal dashed reference. ``styles`` maps
    the series key to (color, marker); defaults to EXECUTOR_STYLE (per-packing
    metrics pass PACKING_STYLE instead)."""
    if styles is None:
        styles = EXECUTOR_STYLE
    for e, pk, xs, ys, label in plotted:
        color, marker = styles[e]
        if e == "serial":
            ax.axhline(sum(ys) / len(ys), color=color, linestyle="--", label=label)
            continue
        ax.plot(xs, ys, marker=marker, color=color, linestyle="-", label=label)


def _ibp_worker_refline(ax, sweep):
    """The '# workers' reference line for IBP plots (diagonal on the worker sweep,
    horizontal on the zipf sweep): IBP above it is parallelism workers can't exploit."""
    if sweep["axis"] == "workers":
        ax.plot(sweep["xvals"], sweep["xvals"], color="#888888", linestyle="--", label="# workers")
    else:
        ax.axhline(sweep["fix"][1], color="#888888", linestyle="--", label="# workers")


def draw_txns_per_sec(plotted, sweep, ylabel, out_path):
    fig, ax = plt.subplots(figsize=(1.875, 1))
    _line(ax, plotted)
    ax.set_xlabel(sweep["xlabel"], labelpad=0)
    ax.set_ylabel("Tput (ktps)", labelpad=0)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def draw_mgas_per_sec(plotted, sweep, ylabel, out_path):
    fig, ax = plt.subplots(figsize=(1.875, 1))
    # Source values are Mgas/s (x10^6); divide by 100 so the axis reads x10^8.
    plotted = [(e, pk, xs, [y / 100.0 for y in ys], label) for e, pk, xs, ys, label in plotted]
    _line(ax, plotted)
    ax.set_xlabel(sweep["xlabel"], labelpad=0)
    ax.set_ylabel("Gas/s ($\\times10^8$)", labelpad=0.5)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def draw_reexec(plotted, sweep, ylabel, out_path):
    fig, ax = plt.subplots(figsize=(1.875, 1))
    _line(ax, plotted)
    formatter = ticker.FuncFormatter(lambda v, _: f"{v:.0f}k" if v > 0 else "0")
    ax.yaxis.set_major_formatter(formatter)
    ax.set_xlabel(sweep["xlabel"], labelpad=0)
    ax.set_ylabel("Count", labelpad=0)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def draw_cpu_util(plotted, sweep, ylabel, out_path):
    fig, ax = plt.subplots(figsize=(4.5, 2.3))
    _line(ax, plotted)
    ax.set_xlabel(sweep["xlabel"])
    ax.set_ylabel(ylabel)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def draw_disk_mbs(plotted, sweep, ylabel, out_path):
    fig, ax = plt.subplots(figsize=(4.5, 2.3))
    _line(ax, plotted)
    ax.set_xlabel(sweep["xlabel"])
    ax.set_ylabel(ylabel)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def draw_disk_iops(plotted, sweep, ylabel, out_path):
    fig, ax = plt.subplots(figsize=(4.5, 2.3))
    _line(ax, plotted)
    ax.set_xlabel(sweep["xlabel"])
    ax.set_ylabel(ylabel)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def draw_txs_per_block(plotted, sweep, ylabel, out_path):
    fig, ax = plt.subplots(figsize=(4.5, 2.3))
    _line(ax, plotted, styles=PACKING_STYLE)
    ax.set_xlabel(sweep["xlabel"])
    ax.set_ylabel(ylabel)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7)
    # fig.tight_layout()
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def draw_ibp_avg(plotted, sweep, ylabel, out_path):
    fig, ax = plt.subplots(figsize=(4.5, 2.3))
    _line(ax, plotted, styles=PACKING_STYLE)
    _ibp_worker_refline(ax, sweep)
    ax.set_xlabel(sweep["xlabel"])
    ax.set_ylabel(ylabel)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
        # Zoom to the data (plus the # workers refline): IBP spans ~2 at high
        # zipf to hundreds at zipf 0, so a fixed range fits neither.
        data_max = max(max(ys) for _, _, _, ys, _ in plotted)
        ax.set_ylim(0, 1.1 * max(data_max, max(sweep["xvals"])))
    else:
        ax.set_yscale("log")  # zipf sweep spans a wide IBP range
    ax.legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def draw_ibp_gas_avg(plotted, sweep, ylabel, out_path):
    fig, ax = plt.subplots(figsize=(1.875, 1))
    _line(ax, plotted, styles=PACKING_STYLE)
    _ibp_worker_refline(ax, sweep)
    ax.set_xlabel(sweep["xlabel"], labelpad=0)
    ax.set_ylabel("IBP", labelpad=-0.5)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
        ax.set_ylim(bottom=0)  # gas-weighted IBP runs higher than the unweighted one
        plt.subplots_adjust(left=0.15, right=0.99, top=0.99, bottom=0.27)
    else:
        ax.set_yscale("log")
        plt.subplots_adjust(left=0.18, right=0.99, top=0.99, bottom=0.27)
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


def draw_ibp_time_avg(plotted, sweep, ylabel, out_path):
    fig, ax = plt.subplots(figsize=(4.5, 2.3))
    _line(ax, plotted, styles=PACKING_STYLE)
    _ibp_worker_refline(ax, sweep)
    ax.set_xlabel(sweep["xlabel"])
    ax.set_ylabel(ylabel)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
        # Zoom to the data (plus the # workers refline); see draw_ibp_avg.
        data_max = max(max(ys) for _, _, _, ys, _ in plotted)
        ax.set_ylim(0, 1.1 * max(data_max, max(sweep["xvals"])))
    else:
        ax.set_yscale("log")
    ax.legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(out_path, dpi=130)
    plt.close(fig)


# Metric key -> its dedicated drawing function.
DRAW = {
    "txnsPerSecExec": draw_txns_per_sec,
    "MgasPerSecExec": draw_mgas_per_sec,
    "reexec": draw_reexec,
    "cpuUtilPct": draw_cpu_util,
    "diskMBs": draw_disk_mbs,
    "diskIOPS": draw_disk_iops,
    "txsPerBlock": draw_txs_per_block,
    "ibpAvg": draw_ibp_avg,
    "ibpGasAvg": draw_ibp_gas_avg,
    "ibpTimeAvg": draw_ibp_time_avg,
}


def render_case(rows, header, sweep_key, set_key, outdir, skipped, dry_run, fmt):
    sweep = SWEEPS[sweep_key]
    mix = SETS[set_key]
    case_dir = os.path.join(outdir, f"{sweep_key}__{set_key}")
    if not dry_run:
        os.makedirs(case_dir, exist_ok=True)

    made = []
    for mkey, col, ylabel in METRICS:
        # SAFETY CHECK: skip metrics whose columns are absent (disk metrics on
        # non-Linux, or any older CSV). See module docstring.
        if not metric_available(header, col):
            skipped.add(mkey)
            continue

        scale = METRIC_SCALE.get(mkey, 1.0)
        if mkey in PACKING_METRICS:
            plotted = _packing_lines(rows, sweep, mix, col, scale)
        else:
            plotted = _executor_lines(rows, sweep, mix, col, scale)
        if not plotted:
            continue

        if dry_run:
            print(f"\n[{sweep_key} | {set_key}] {mkey}  (x = {sweep['xlabel']})")
            for e, pk, xs, ys, label in plotted:
                pts = ", ".join(f"{x:g}:{y:.1f}" for x, y in zip(xs, ys))
                print(f"    {label:24}  {pts}")
            made.append(mkey)
            continue

        out = os.path.join(case_dir, f"{mkey}.{fmt}")
        print(f"({mkey}: {ylabel})")
        DRAW[mkey](plotted, sweep, ylabel, out)
        made.append(mkey)

    return case_dir, made


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    repo = os.path.dirname(os.path.dirname(here))
    default_csv = os.path.join(repo, "tests", "microbench", "repack_zipf_sweep.csv")

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--csv", default=default_csv, help="sweep CSV (default: %(default)s)")
    ap.add_argument("--outdir", default=None, help="output dir (default: <csv dir>/repack_sweep_plots)")
    ap.add_argument("--dry-run", action="store_true", help="print series instead of rendering")
    ap.add_argument("--format", choices=["pdf", "png", "pgf"], default="pdf",
                    help="output format rendered via matplotlib (default: pdf)")
    args = ap.parse_args()

    if not os.path.exists(args.csv):
        sys.exit(f"csv not found: {args.csv}")
    outdir = args.outdir or os.path.join(os.path.dirname(os.path.abspath(args.csv)), "repack_sweep_plots")

    fmt = args.format
    if fmt == "pgf":
        matplotlib.use("pgf")
        matplotlib.rcParams.update({
            "pgf.texsystem": "pdflatex",    # Use pdflatex, xelatex, or lualatex
            "font.family": "serif",         # Match document font family
            "text.usetex": True,            # Process text/math via LaTeX
            "pgf.rcfonts": False,           # Prevent Matplotlib from forcing its own fonts
        })

    if not args.dry_run:
        print(f"rendering {fmt.upper()} -> {outdir}")

    with open(args.csv) as fh:
        reader = csv.DictReader(fh)
        header = reader.fieldnames or []
        rows = list(reader)
    if not rows:
        sys.exit("csv has no data rows")

    skipped = set()
    total = 0
    for sweep_key in SWEEPS:
        for set_key in SETS:
            case_dir, made = render_case(rows, header, sweep_key, set_key, outdir, skipped, args.dry_run, fmt)
            total += len(made)
            if not args.dry_run:
                print(f"{case_dir}: {len(made)} plots {sorted(made)}")

    print(f"\n{'(dry-run) ' if args.dry_run else ''}{total} plots across {len(SWEEPS)*len(SETS)} cases.")
    if skipped:
        print(
            "SKIPPED (columns absent from CSV): "
            + ", ".join(sorted(skipped))
            + "\n  -> re-run BenchmarkRepackEndToEndMicrobench with the hardware-instrumented\n"
            "     build, re-parse to CSV, then these will render automatically."
        )


if __name__ == "__main__":
    main()
