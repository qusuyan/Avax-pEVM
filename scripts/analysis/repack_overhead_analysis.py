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
        commit, re-execution, scheduler, idle}, stacked so the segments sum to
        exec_time_ns * workers ("scheduler" = worker_run_time - sum of the four
        named parts, i.e. recorded spin-wait plus uninstrumented scheduling;
        "idle" = exec_time * workers - worker_run_time, i.e. worker capacity
        never used). The y-axis is cut off just above the tallest busy stack;
        clipped bars carry their true total at the top. Covers
        BREAKDOWN_EXECUTORS at the BREAKDOWN_WORKER_COUNTS subset of counts.
  4. throughput_vs_workers
        Aggregate execution throughput (total txns / total exec_time over the run)
        vs worker count (one line per executor; serial drawn as a worker-independent
        reference line).
  5. throughput_cdf
        CDF of per-block execution throughput (txns / exec_time) at a fixed worker
        count (--cdf-workers, default 8), one line per executor plus serial.

Styling (executor labels/colors, grid, dpi) is kept consistent with
scripts/analysis/reexec_repack_analysis.py and repack_sweep_analysis.py.

All aggregates are per-block means over the run, after skipping the first --warmup
blocks. Missing files/columns are skipped, not fatal.

With --voluntary-only, a second copy of every figure is rendered into a
voluntary/ subdirectory, restricted to blocks the packer emitted voluntarily
(forced=0 in the corresponding IBP metadata file). Blocks forced out at a batch
boundary (forced=1) are excluded. The default figure set is unchanged.

Usage:
  repack_overhead_analysis.py [--datadir DIR] [--outdir DIR] [--format pdf|png]
                              [--warmup N] [--cdf-workers W] [--dry-run]
                              [--voluntary-only] [--ibp-dir DIR]
"""
from __future__ import annotations

import argparse
import csv
import math
import os
import re
import sys


import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
plt.rcParams["font.size"] = "8"
plt.rcParams["lines.markersize"] = 4
plt.rcParams["lines.linewidth"] = 1.0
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

# Fallback worker counts; main() replaces this with the counts actually present
# in the data dir, so figures extend automatically as experiments grow.
WORKER_COUNTS = [1, 2, 4, 6, 8, 10, 12, 14, 16]

# Executor plotting order. Labels/colors are kept in sync with
# reexec_repack_analysis.py and repack_sweep_analysis.py so an executor reads and
# renders the same across every figure.
EXECUTORS = [
    "sequential-validate",
    "block-stm",
    "informed",
    "deterministic",
    "deterministic-block-stm",
    "deterministic-prebuilt",
]
EXECUTOR_LABELS = {
    "serial": "Serial",
    "sequential-validate": "OCC",
    "block-stm": "RapidLane",
    "informed": "Informed",
    "deterministic": "Det-OCC",
    "deterministic-block-stm": "Det-BlockSTM",
    "deterministic-prebuilt": "Det-Prebuilt",
}
EXECUTOR_COLORS = {
    "serial": "#444444",
    "sequential-validate": "#1f77b4",
    "block-stm": "#2ca02c",
    "informed": "#8c564b",
    "deterministic": "#ff7f0e",
    "deterministic-prebuilt": "#d62728",
    "deterministic-block-stm": "#9467bd",
}
# Per-executor marker, matching EXECUTOR_STYLE in repack_sweep_analysis.py.
# deterministic-block-stm takes the next unused slot ("X"), as in
# EXECUTOR_MARKERS in reexec_repack_analysis.py.
EXECUTOR_MARKER = {
    "serial": "o",
    "sequential-validate": "s",
    "block-stm": "^",
    "deterministic": "D",
    "deterministic-prebuilt": "v",
    "deterministic-block-stm": "X",
    "informed": "P",
}

# Worker-time breakdown is only meaningful for the executors whose logs carry the
# full worker-timing schema (worker_run_time_ns). sequential-validate and
# block-stm are included for comparison: they don't instrument per-worker
# read-set validation (validation happens at block level), so that segment
# renders as zero and the cost lands in "Scheduler".
BREAKDOWN_EXECUTORS = [
    "sequential-validate",
    "block-stm",
    "informed",
    "deterministic",
    "deterministic-block-stm",
    "deterministic-prebuilt",
]
# The breakdown figure plots this subset of worker counts (those present in the
# data); the other figures use every count found.
BREAKDOWN_WORKER_COUNTS = [4, 8, 12, 16]
# Compact group labels for the breakdown figure only: five groups share one
# column-width figure, so the full EXECUTOR_LABELS collide.
BREAKDOWN_GROUP_LABELS = {
    "sequential-validate": "OCC",
    "block-stm": "RapidLane",
    "informed": "Informed",
    "deterministic": "Rota-OCC",
    "deterministic-block-stm": "Rota-BlockSTM",
    "deterministic-prebuilt": "Rota-Prebuilt",
}
# (column, label); "scheduler" and "idle" are appended at render time. Order is
# bottom-to-top stacking order.
BREAKDOWN = [
    ("first_execution_time_ns", "Execution Tasks"),
    ("readset_validation_time_ns", "Read-set Validate"),
    ("write_set_commit_time_ns", "Write-set Commit"),
    ("reexecution_time_ns", "Reexecution"),
]
# Scheduler time: worker_run_time - the named parts above, i.e. everything the
# workers ran that isn't transaction work — recorded spin-wait plus whatever the
# executor didn't instrument (block-stm's spin-waiting in particular).
BREAKDOWN_SCHEDULER = "Scheduler"
# Idle worker capacity: the block ran for exec_time_ns with `workers` workers
# available, so exec_time_ns * workers - worker_run_time_ns is time workers
# spent not running at all (as opposed to spinning). Stacked on top, taking the
# total bar height to exec_time * workers.
BREAKDOWN_IDLE = "Idle"
BREAKDOWN_COLORS = {
    "Execution Tasks": "#4c78a8",
    "Read-set Validate": "#72b7b2",
    "Write-set Commit": "#54a24b",
    "Reexecution": "#eeca3b",
    "Scheduler": "#e45756",
    "Idle": "#b0b0b0",
}

# Columns the aggregator needs (sum-of-column / count = per-block mean).
SUM_COLS = [
    "txns", "exec_time_ns", "reexecutes", "reexecuted_txns",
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


# --- IBP (in-block-parallelism) metadata join (used only by --voluntary-only) --
#
# Unlike the reexec analysis -- where each executor replays the block layout it
# would produce in production (deterministic* -> cross-worker, others ->
# sequential-fill) -- the overhead experiment replays ONE common block set for
# every executor, built with the cross-worker packing policy. So every config here
# joins to the cross-worker IBP metadata, whose `forced` column records whether
# each repacked block was emitted voluntarily (forced=0) or cut under duress
# (forced=1, e.g. the packer ran out of transactions at a batch boundary).


def ibp_path_for(executor, workers, ibp_dir):
    """Path to the cross-worker IBP metadata CSV for a config. Serial has no worker
    count of its own, so it joins to the 1-worker cross-worker build."""
    w = 1 if executor == "serial" else workers
    return os.path.join(ibp_dir, f"cw-lazyopen75-{w}-ibp.csv")


def load_ibp_forced(path):
    """The `forced` column of an IBP metadata CSV as a list of floats indexed by
    block_index (blocks are logged one-per-row in execution order, from 0), or
    None if the file carries no `forced` column."""
    with open(path, newline="") as fh:
        reader = csv.reader(fh)
        try:
            header = next(reader)
        except StopIteration:
            raise ValueError(f"{path} is empty")
        idx = {name: i for i, name in enumerate(header)}
        if "forced" not in idx:
            return None
        fi, bi = idx["forced"], idx.get("block_index")
        rows = []
        for row in reader:
            if len(row) <= fi:
                continue
            b = _f(row[bi]) if bi is not None and len(row) > bi else None
            rows.append((b, _f(row[fi])))
    # Sort by block_index when the column is present so `forced` is ordered by
    # execution order regardless of the file's row order.
    if any(b is not None for b, _ in rows):
        rows.sort(key=lambda r: (r[0] is None, r[0]))
    return [f for _, f in rows]


def load_file(path, warmup, forced=None):
    """Stream one per-block CSV: skip the first `warmup` rows, accumulate column sums
    for per-block means, and collect each block's execution throughput
    (txns / exec_time, tx/s). Returns (means, throughput_list) or None if empty.

    When `forced` (an IBP `forced` array indexed by block_index) is supplied, only
    voluntarily-emitted blocks (forced=0) are counted; force-emitted blocks
    (forced=1) are skipped -- this is how --voluntary-only restricts the aggregates.
    If that filter would leave no blocks at all, the file's first (post-warmup)
    block is counted instead, with a warning, so the config still appears in the
    voluntary figures."""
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
        # Row position within the file == the IBP block_index (one row per repacked
        # block, execution order, from 0). enumerate counts every data row, so it
        # stays aligned across warmup/malformed rows we skip below.
        def accumulate(row):
            nonlocal n
            for c in present:
                v = _f(row[idx[c]])
                if v is not None:
                    sums[c] += v
            n += 1
            if ti is not None and ei is not None:
                t, e = _f(row[ti]), _f(row[ei])
                if t is not None and e is not None and e > 0:
                    tput.append(t / (e / NS_PER_S))

        first_row = None
        for row_no, row in enumerate(reader):
            if row_no < warmup or len(row) < len(header):
                continue
            if first_row is None:
                first_row = row
            if forced is not None:
                if row_no >= len(forced):
                    raise ValueError(
                        f"{os.path.basename(path)} has block_index {row_no} but its "
                        f"IBP metadata only has {len(forced)} rows")
                if forced[row_no] != 0:
                    continue
            accumulate(row)
    if n == 0 and forced is not None and first_row is not None:
        # Every block was force-emitted; keep the file's first block so the
        # config still appears in the voluntary figures.
        warn(f"no voluntarily-emitted blocks in {os.path.basename(path)}; "
             "including its first block in the voluntary figures instead.")
        accumulate(first_row)
    if n == 0:
        return None
    means = {c: (sums[c] / n if c in present else None) for c in SUM_COLS}
    means["_blocks"] = n
    return means, tput


def discover(datadir, warmup, ibp_dir=None):
    """Load every recognized overhead CSV. Returns (agg, tput) keyed by
    (executor, workers).

    When `ibp_dir` is supplied (i.e. under --voluntary-only) the aggregates are
    restricted to voluntarily-emitted blocks by joining each config's IBP `forced`
    column; a missing IBP file for a matched config is fatal."""
    agg, tput = {}, {}
    for fname in sorted(os.listdir(datadir)):
        cfg = parse_config(fname)
        if cfg is None:
            continue
        forced = None
        if ibp_dir is not None:
            executor, workers = cfg
            ibp_path = ibp_path_for(executor, workers, ibp_dir)
            if not os.path.isfile(ibp_path):
                sys.exit(
                    f"IBP metadata for {fname} not found at {ibp_path}; needed by "
                    "--voluntary-only to resolve voluntarily-emitted blocks")
            forced = load_ibp_forced(ibp_path)
            if forced is None:
                print(f"Note: {os.path.basename(ibp_path)} has no 'forced' column; "
                      f"treating all {fname} blocks as voluntarily emitted.")
        loaded = load_file(os.path.join(datadir, fname), warmup, forced)
        if loaded is None:
            continue
        agg[cfg], tput[cfg] = loaded
    return agg, tput


def warn(msg):
    print("WARNING: " + msg, file=sys.stderr)


# --- matplotlib (lazy so --dry-run needs no matplotlib) ----------------------

def save(fig, outdir, name, fmt):
    path = os.path.join(outdir, f"{name}.{fmt}")
    fig.savefig(path, dpi=300)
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
    series, serial_v = _collect(agg, lambda m: m.get("cpu_utilization_percent") / 100)
    if not series and serial_v is None:
        return []
    if dry:
        return _dump("resource_cpu", series, serial_v)
    fig, ax = plt.subplots(figsize=(1.875, 1))
    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", label=EXECUTOR_LABELS[ex])
    if serial_v is not None:
        ax.axhline(serial_v, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   label=EXECUTOR_LABELS["serial"])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel("CPU (×100%)", labelpad=0)
    ax.set_ylim(bottom=0, top=11)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    p = save(fig, outdir, "resource_cpu", fmt)
    plt.close(fig)
    return [p]


def fig_resource_disk_mbs(agg, outdir, fmt, dry):
    series, serial_v = _collect(agg, disk_mbs)
    if not series and serial_v is None:
        return []
    if dry:
        return _dump("resource_disk_mbs", series, serial_v)
    fig, ax = plt.subplots(figsize=(1.875, 1))
    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", label=EXECUTOR_LABELS[ex])
    if serial_v is not None:
        ax.axhline(serial_v, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   label=EXECUTOR_LABELS["serial"])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel("Disk (MB/s)", labelpad=0)
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.15, right=0.99, top=0.99, bottom=0.27)
    p = save(fig, outdir, "resource_disk_mbs", fmt)
    plt.close(fig)
    return [p]


def fig_resource_disk_iops(agg, outdir, fmt, dry):
    series, serial_v = _collect(agg, disk_iops)
    if not series and serial_v is None:
        return []
    if dry:
        return _dump("resource_disk_iops", series, serial_v)
    fig, ax = plt.subplots(figsize=(1.875, 1))
    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", label=EXECUTOR_LABELS[ex])
    if serial_v is not None:
        ax.axhline(serial_v, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   label=EXECUTOR_LABELS["serial"])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel("Disk (k IO/s)", labelpad=0)
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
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
    fig, ax = plt.subplots(figsize=(1.875, 1))
    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", label=EXECUTOR_LABELS[ex])
    if serial_v is not None:
        ax.axhline(serial_v, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   label=EXECUTOR_LABELS["serial"])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel("Exec Task (us)", labelpad=1, loc='top')
    ax.set_ylim(bottom=0)
    ax.tick_params(axis='y', pad=1, labelrotation=90, labelrotation_mode='ytick')
    plt.subplots_adjust(left=0.15, right=0.99, top=0.99, bottom=0.27)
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


def reexec_first_exec_ms_per_tx(m):
    """Average first-execution time (ms) of the transactions that get re-executed:
    reexecution_first_execution_time_ns / `reexecuted_txns`.

    The denominator is `reexecuted_txns` (DISTINCT txns re-executed) and not
    `reexecutes` (re-execution attempts): reexecution_first_execution_time_ns is
    summed once per distinct re-executed txn, so distinct is the matching count.
    They coincide for OCC/deterministic (each re-executes once) but diverge for
    block-stm (a txn re-executes several times), where dividing by attempts would
    understate the per-txn cost. None when nothing re-executed or the column is
    absent (older logs predating reexecuted_txns)."""
    first, cnt = m.get("reexecution_first_execution_time_ns"), m.get("reexecuted_txns")
    if first is None or cnt is None or cnt <= 0:
        return None
    return first / cnt / 1e6  # ns/distinct reexec'd txn -> ms


def fig_reexec_speedup(agg, outdir, fmt, dry):
    # No serial reference (serial never re-executes); det-prebuilt is dropped
    # automatically (its reexecution_time is 0 -> value_fn returns None).
    series, serial_v = _collect(agg, reexec_speedup, include_serial=False)
    # Companion bars: mean first-exec time of the re-executed txns (right y-axis),
    # for every executor that re-executes. Now that the per-txn average divides by
    # the distinct-txn count (reexec_first_exec_us_per_tx), block-stm is included too.
    bar_series, _ = _collect(agg, reexec_first_exec_ms_per_tx, include_serial=False)
    if not series:
        return []
    if dry:
        _dump("reexec_speedup", series, serial_v)
        return _dump("reexec_reexecuted_txn_exec_us", bar_series, None)
    from matplotlib.patches import Patch
    from matplotlib.lines import Line2D
    fig, ax = plt.subplots(figsize=(2.5, 1))

    # Secondary axis carries the bars. Draw it *underneath* the speedup lines:
    # give the line axis a higher z-order and hide its (opaque) background patch so
    # the bars on ax2 remain visible through it.
    ax2 = ax.twinx()
    ax.set_zorder(ax2.get_zorder() + 1)
    ax.patch.set_visible(False)

    bar_execs = [ex for ex in EXECUTORS if ex in bar_series]
    n = len(bar_execs)
    # Worker-count ticks in play are spaced by >=2, so a group width of 1.5
    # (bars dodged around each worker count) never collides with the neighbour.
    group_w = 1.5
    bw = group_w / max(n, 1)
    # block-stm re-executes few but very expensive txns (~20ms/txn) while OCC and
    # deterministic re-execute many cheap ones (~0.7ms), spanning >1 order of
    # magnitude, so the bar axis is log-scaled. Anchor bars at a power-of-10 floor
    # just below the smallest value so each spans a visible, non-negative height.
    for j, ex in enumerate(bar_execs):
        xs, ys = bar_series[ex]
        offs = (j - (n - 1) / 2) * bw
        ax2.bar([x + offs for x in xs], ys, bw,
                color=EXECUTOR_COLORS[ex], alpha=0.5, edgecolor="none", zorder=1)
    ax2.set_ylabel("Exec Task (ms)", labelpad=1, loc='top')
    ax2.set_ylim(bottom=0, top=1.12)
    ax2.set_yticks([0,1])

    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", label=EXECUTOR_LABELS[ex])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel("Speedup (x)", labelpad=0)
    ax.set_ylim(bottom=0, top=2.5)
    ax.spines["right"].set_visible(True) 
    # Lines are per-executor; the faint bar shares each executor's color, so one
    # neutral proxy explains the bars rather than doubling every legend entry.
    handles = [
        Line2D([], [], color="black", label="Speedup"),
        Patch(facecolor="black", alpha=0.5, edgecolor="none", label="Exec Task")
    ]
    ax.legend(handles=handles, ncols=2, loc=(0.02,0.75), columnspacing=0.8, handlelength=0.8, handletextpad=0.3)
    plt.subplots_adjust(left=0.1, right=0.90, top=0.99, bottom=0.27)
    p = save(fig, outdir, "reexec_speedup", fmt)
    plt.close(fig)
    return [p]


# --- figure 3: worker time breakdown (OCC + block-stm + deterministic family)


def grouped_positions(n_groups, n_per_group, width=0.8):
    bw = width / n_per_group
    return [[g - width / 2 + bw / 2 + j * bw for j in range(n_per_group)] for g in range(n_groups)], bw


def fig_worker_breakdown(agg, outdir, fmt, dry):
    required = [col for col, _ in BREAKDOWN] + ["worker_run_time_ns", "exec_time_ns"]
    labels = [lab for _, lab in BREAKDOWN] + [BREAKDOWN_SCHEDULER, BREAKDOWN_IDLE]
    wcs = [w for w in WORKER_COUNTS if w in BREAKDOWN_WORKER_COUNTS]
    skipped = []
    data = {}
    for ex in BREAKDOWN_EXECUTORS:
        rows = []
        for w in wcs:
            m = agg.get((ex, w))
            if m is None:
                continue
            if any(m.get(c) is None for c in required):
                skipped.append(f"{ex}/w{w}")
                continue
            parts = {lab: m[col] for col, lab in BREAKDOWN}
            run = m["worker_run_time_ns"]
            scheduler = run - sum(parts.values())
            if scheduler < -1e-6 * max(run, 1):
                warn(f"worker_time_breakdown: {ex}/w{w} named parts exceed worker_run_time "
                     f"by {-scheduler / NS_PER_MS:.1f}ms; 'scheduler' clamped to 0.")
            parts[BREAKDOWN_SCHEDULER] = max(0.0, scheduler)
            idle = m["exec_time_ns"] * w - run
            if idle < -1e-6 * max(run, 1):
                warn(f"worker_time_breakdown: {ex}/w{w} worker_run_time exceeds "
                     f"exec_time * workers by {-idle / NS_PER_MS:.1f}ms; 'idle' clamped to 0.")
            parts[BREAKDOWN_IDLE] = max(0.0, idle)
            rows.append((w, {lab: parts[lab] / NS_PER_S for lab in labels}))
        if rows:
            data[ex] = rows
    execs = [ex for ex in BREAKDOWN_EXECUTORS if ex in data]
    if skipped:
        warn("worker_time_breakdown: skipped configs lacking the full worker-timing "
             "schema: " + ", ".join(skipped))
    if not execs:
        return []

    if dry:
        print("\n[worker_time_breakdown] mean sec/block, segments sum to exec_time * workers")
        for ex in execs:
            for w, parts in data[ex]:
                seg = " ".join(f"{lab.split()[0]}={parts[lab]:.0f}" for lab in labels)
                print(f"    {EXECUTOR_LABELS[ex]:24} w{w}: {seg}  (run={sum(parts.values()):.0f})")
        return ["worker_time_breakdown"]

    # Width scales with the executor-group count (2 groups -> the original 4.5).
    width = 0.9
    fig, ax = plt.subplots(figsize=(5, 1))
    pos, bw = grouped_positions(len(execs), len(wcs), width)
    # Idle capacity dwarfs the busy segments at high worker counts, so cap the
    # y-axis just above the tallest busy (non-idle) stack; clipped bars get
    # their true total printed at the top.
    busy_max = max(sum(parts[lab] for lab in labels if lab != BREAKDOWN_IDLE)
                   for rows in data.values() for _, parts in rows)
    cutoff = busy_max * 1.2
    legend_done = False
    tick_x, tick_lab = [], []
    for gi, ex in enumerate(execs):
        for w, parts in data[ex]:
            x = pos[gi][wcs.index(w)]
            tick_x.append(x)
            tick_lab.append(str(w))
            bottom = 0.0
            for lab in labels:
                ax.bar(x, parts[lab], bw, bottom=bottom, color=BREAKDOWN_COLORS[lab],
                       label=lab if not legend_done else None)
                bottom += parts[lab]
            legend_done = True
            if bottom > cutoff:
                ax.text(x, cutoff * 0.97, f"{bottom:.1f}", ha="center", va="top", fontsize=6, color="black")
    ax.set_xticks(tick_x)
    ax.set_xticklabels(tick_lab)
    tick_locations = ax.get_yticks()
    ax.set_yticks([t for t in tick_locations if t.is_integer()])
    ax.set_ylim(bottom=0, top=cutoff)
    ax.set_xlim(left=-0.55, right=len(execs) - 1 + .55)
    ax.tick_params(axis='x', labelsize=7)
    # Executor group labels under the worker ticks.
    for gi, ex in enumerate(execs):
        ax.text(gi, -0.24, BREAKDOWN_GROUP_LABELS.get(ex, EXECUTOR_LABELS[ex]),
                transform=ax.get_xaxis_transform(), ha="center", va="top")
    ax.set_ylabel("Worker Time (s)", labelpad=0, loc='top')
    ax.legend(ncol=1, handlelength=0.8, handletextpad=0.3, loc=(1.0, -0.1),
              fontsize=7, labelspacing=0.25, handleheight=0.7)
    plt.subplots_adjust(left=0.05, right=0.80, top=0.99, bottom=0.27)
    p = save(fig, outdir, "worker_time_breakdown", fmt)
    plt.close(fig)
    return [p]


# --- figure 4: aggregate throughput vs worker count -------------------------


def agg_throughput_ktps(m):
    """Aggregate execution throughput (k tx/s): total txns / total exec time over
    the run. Both quantities are per-block means over the same blocks, so their
    ratio equals sum(txns) / sum(exec_time). None when exec time is missing/zero."""
    tx, ex = m.get("txns"), m.get("exec_time_ns")
    if tx is None or ex is None or ex <= 0:
        return None
    return tx / (ex / NS_PER_S) / 1000  # tx/s -> k tx/s


def fig_throughput_vs_workers(agg, outdir, fmt, dry):
    series, serial_v = _collect(agg, agg_throughput_ktps)
    if not series and serial_v is None:
        return []
    if dry:
        return _dump("throughput_vs_workers", series, serial_v)
    fig, ax = plt.subplots(figsize=(1.875, 1))
    for ex in EXECUTORS:
        if ex not in series:
            continue
        xs, ys = series[ex]
        ax.plot(xs, ys, color=EXECUTOR_COLORS[ex], marker=EXECUTOR_MARKER[ex],
                linestyle="-", label=EXECUTOR_LABELS[ex])
    if serial_v is not None:
        ax.axhline(serial_v, color=EXECUTOR_COLORS["serial"], linestyle="--",
                   label=EXECUTOR_LABELS["serial"])
    ax.set_xticks(WORKER_COUNTS)
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel("Tput (ktps)", labelpad=0)
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    p = save(fig, outdir, "throughput_vs_workers", fmt)
    plt.close(fig)
    return [p]


# --- figure 5: throughput CDF ------------------------------------------------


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

    fig, ax = plt.subplots(figsize=(3.5, 2))
    order = EXECUTORS + ["serial"]
    for ex in order:
        if ex not in series:
            continue
        v = [x/1000 for x in series[ex]]
        n = len(v)
        ys = [(i + 1) / n for i in range(n)]
        style = "--" if ex == "serial" else "-"
        ax.plot(v, ys, color=EXECUTOR_COLORS[ex], linestyle=style,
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


def render_all(agg, tput, outdir, fmt, dry, cdf_workers):
    """Render (or, under `dry`, dump) the full figure set for `agg`/`tput` into
    `outdir`. Returns the list of artifacts made."""
    made = []
    made += fig_resource_cpu(agg, outdir, fmt, dry)
    made += fig_resource_disk_mbs(agg, outdir, fmt, dry)
    made += fig_resource_disk_iops(agg, outdir, fmt, dry)
    made += fig_first_exec_time(agg, outdir, fmt, dry)
    made += fig_reexec_speedup(agg, outdir, fmt, dry)
    made += fig_worker_breakdown(agg, outdir, fmt, dry)
    made += fig_throughput_vs_workers(agg, outdir, fmt, dry)
    made += fig_throughput_cdf(tput, outdir, fmt, dry, cdf_workers)
    return made


def main():
    repo = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    default_datadir = os.path.join(os.path.dirname(repo), "data", "overhead")
    ap = argparse.ArgumentParser(description="repack overhead analysis")
    ap.add_argument("--datadir", default=default_datadir, help="dir of per-block CSVs (default: %(default)s)")
    ap.add_argument("--outdir", default=None, help="output dir (default: <datadir>/overhead_plots)")
    ap.add_argument("--format", choices=["pdf", "png", "pgf"], default="pdf")
    ap.add_argument("--warmup", type=int, default=100, help="skip the first N blocks per file (default: 100)")
    ap.add_argument("--cdf-workers", type=int, default=None,
                    help="worker count for the throughput CDF (default: max available)")
    ap.add_argument("--dry-run", action="store_true", help="print aggregates instead of rendering")
    ap.add_argument("--voluntary-only", action="store_true",
                    help="also render a second figure set (in a voluntary/ subdir) "
                         "restricted to blocks the packer emitted voluntarily "
                         "(forced=0 in the IBP metadata); force-emitted blocks are excluded")
    ap.add_argument("--ibp-dir", default=None,
                    help="dir of cross-worker IBP metadata CSVs (cross-worker-{w}-ibp.csv) "
                         "consulted by --voluntary-only for each block's `forced` flag "
                         "(default: <datadir>/../../ibp)")
    args = ap.parse_args()

    if args.format == "pgf":
        matplotlib.use("pgf")
        matplotlib.rcParams.update({
            "pgf.texsystem": "pdflatex",    # Use pdflatex, xelatex, or lualatex
            "font.family": "serif",         # Match document font family
            "text.usetex": True,            # Process text/math via LaTeX
            "pgf.rcfonts": False,           # Prevent Matplotlib from forcing its own fonts
        })
        
    if not os.path.isdir(args.datadir):
        sys.exit(f"datadir not found: {args.datadir}")
    outdir = args.outdir or os.path.join(args.datadir, "overhead_plots")
    # IBP metadata lives beside the data root (a sibling of <datadir>'s parent),
    # e.g. .../data/overhead -> .../ibp.
    ibp_dir = args.ibp_dir or os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(args.datadir))), "ibp")

    agg, tput = discover(args.datadir, args.warmup)
    if not agg:
        sys.exit(f"no recognized overhead CSVs in {args.datadir}")
    configs = ", ".join(f"{ex}{'' if w is None else '/w' + str(w)}"
                        for ex, w in sorted(agg, key=lambda c: (c[0], c[1] or 0)))
    print(f"loaded {len(agg)} configs ({configs})")

    # Restrict the figures' worker axis to the counts actually present, so the
    # plots extend automatically as experiments grow (and stay tidy on older,
    # smaller datasets).
    global WORKER_COUNTS
    present = sorted({w for _ex, w in agg if w is not None})
    if present:
        WORKER_COUNTS = present
    cdf_workers = args.cdf_workers if args.cdf_workers is not None else (
        max(WORKER_COUNTS) if present else 8)

    if not args.dry_run:
        os.makedirs(outdir, exist_ok=True)
        print(f"rendering {args.format.upper()} -> {outdir}")

    made = render_all(agg, tput, outdir, args.format, args.dry_run, cdf_workers)
    print(f"\n{'(dry-run) ' if args.dry_run else ''}{len(made)} figures.")

    # Second figure set restricted to voluntarily-emitted blocks (forced=0 in the
    # IBP metadata), written to a voluntary/ subdir. The default set above is left
    # untouched.
    if args.voluntary_only:
        if not os.path.isdir(ibp_dir):
            sys.exit(f"--voluntary-only: IBP metadata dir not found: {ibp_dir}")
        vsub = os.path.join(outdir, "voluntary")
        vagg, vtput = discover(args.datadir, args.warmup, ibp_dir)
        full_blocks = sum(m["_blocks"] for m in agg.values())
        vol_blocks = sum(m["_blocks"] for m in vagg.values())
        print(f"\nVoluntary-only set: dropped {full_blocks - vol_blocks} of {full_blocks} "
              f"force-emitted (forced=1) blocks; "
              f"{'dumping aggregates' if args.dry_run else 'writing plots to ' + vsub}")
        if not args.dry_run:
            os.makedirs(vsub, exist_ok=True)
        vmade = render_all(vagg, vtput, vsub, args.format, args.dry_run, cdf_workers)
        print(f"{'(dry-run) ' if args.dry_run else ''}{len(vmade)} voluntary figures.")


if __name__ == "__main__":
    main()
