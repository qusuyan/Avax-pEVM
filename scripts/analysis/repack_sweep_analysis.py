#!/usr/bin/env python3
"""Sweep-plot analysis for the repack microbenchmark CSV (repack_zipf_sweep.csv,
produced by parse_repack_sweep.py from BenchmarkRepackEndToEndMicrobench output).

It renders two sweeps x two comparison sets x eight metrics = 32 plots:

Sweeps
  workers_sweep_zipf1.5 : x = worker count {1,2,4,6,8}, zipf fixed at 1.5
  zipf_sweep_w8         : x = zipf {0..2.0},            workers fixed at 8

Comparison sets (which packing each executor is drawn from)
  setA_best_packing     : serial / sequential-validate / block-stm on seqfill,
                          deterministic / deterministic-prebuilt on cw_fillsender
  setB_all_cwfillsender : all five executors on cw_fillsender

Metrics (one plot each)
  txnsPerSecExec, MgasPerSecExec, cpuUtilPct,
  diskMBs   (= diskReadMBs   + diskWriteMBs,   aggregated read+write),
  diskIOPS  (= diskReadIOPS  + diskWriteIOPS,  aggregated read+write),
  ibpAvg, ibpGasAvg, ibpTimeAvg
    ibpAvg     = tx count / longest RAW dependency chain (unweighted hops).
    ibpGasAvg  = total block gas / gas along the max-gas dependency chain.
    ibpTimeAvg = total block exec time / time along the max-time dependency chain.
    The three "longest chains" differ because the per-node weight differs; the gas
    and time variants reveal whether the parallelizable txns are the cheap ones.

serial is single-threaded, so it ignores the worker axis: in the workers sweep it
is drawn as a flat reference at its w=1 value; in the zipf sweep it is taken from
its w=1 row at each zipf (the fixed workers=8 filter does not apply to it).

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
  repack_sweep_analysis.py [--csv PATH] [--outdir DIR] [--format auto|png|svg] [--dry-run]

Output goes to <outdir>/<sweep>__<set>/<metric>.<ext>. --format auto (default) emits
PNG via matplotlib when it is installed, otherwise falls back to a dependency-free
SVG renderer so figures are always produced (force either with --format). --dry-run
uses only the standard library and prints the series instead of rendering.
"""
from __future__ import annotations

import argparse
import csv
import os
import sys

# --- experiment layout -------------------------------------------------------

EXECUTOR_ORDER = [
    "serial",
    "sequential-validate",
    "block-stm",
    "deterministic",
    "deterministic-prebuilt",
]

# (line color, marker) per executor, kept identical across every plot.
EXECUTOR_STYLE = {
    "serial": ("#444444", "o"),
    "sequential-validate": ("#1f77b4", "s"),
    "block-stm": ("#2ca02c", "^"),
    "deterministic": ("#ff7f0e", "D"),
    "deterministic-prebuilt": ("#d62728", "v"),
}

# Each set maps executor -> the packing policy it is drawn from.
SETS = {
    "setA_best_packing": {
        "serial": "seqfill",
        "sequential-validate": "seqfill",
        "block-stm": "seqfill",
        "deterministic": "cwfillsender",
        "deterministic-prebuilt": "cwfillsender",
    },
    "setB_all_cwfillsender": {e: "cwfillsender" for e in EXECUTOR_ORDER},
}
SET_TITLE = {
    "setA_best_packing": "best-packing mix (seqfill: serial/seq-val/block-stm; cw: deterministic[-prebuilt])",
    "setB_all_cwfillsender": "all executors on cw_fillsender",
}

# axis: which column varies; fix: (column, value) held constant.
SWEEPS = {
    "workers_sweep_zipf1.5": {
        "axis": "workers",
        "fix": ("zipf", 1.5),
        "xvals": [1, 2, 4, 6, 8],
        "xlabel": "worker count",
    },
    "zipf_sweep_w8": {
        "axis": "zipf",
        "fix": ("workers", 8),
        "xvals": [0.0, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75, 2.0],
        "xlabel": "zipf skew s (= conflict rate, NumKeys=1)",
    },
}

# (key, source column(s), y-axis label). A tuple source is summed (read+write).
METRICS = [
    ("txnsPerSecExec", "txnsPerSecExec", "txns / s (exec time)"),
    ("MgasPerSecExec", "MgasPerSecExec", "Mgas / s (exec time)"),
    ("cpuUtilPct", "cpuUtilPct", "CPU utilization (%, coreth; 100% ≈ 1 core)"),
    ("diskMBs", ("diskReadMBs", "diskWriteMBs"), "disk MB/s (read+write)"),
    ("diskIOPS", ("diskReadIOPS", "diskWriteIOPS"), "disk IOPS (read+write)"),
    ("ibpAvg", "ibpAvg", "intra-block parallelism (avg)"),
    ("ibpGasAvg", "ibpGasAvg", "IBP weighted by consumed gas (avg)"),
    ("ibpTimeAvg", "ibpTimeAvg", "IBP weighted by exec time (avg)"),
]
HARDWARE_KEYS = {"cpuUtilPct", "diskMBs", "diskIOPS"}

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
    """Numeric value of a metric for a row; tuple columns are summed (and any
    missing component makes the whole value missing)."""
    if isinstance(col, tuple):
        parts = [num(row.get(c)) for c in col]
        if any(p is None for p in parts):
            return None
        return sum(parts)
    return num(row.get(col))


def metric_available(header, col):
    cols = col if isinstance(col, tuple) else (col,)
    return all(c in header for c in cols)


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


def have_matplotlib():
    try:
        import matplotlib  # noqa: F401

        return True
    except Exception:
        return False


def _xpos(sweep, x, px0, px1):
    """Pixel x for sweep position x: even spacing on the workers axis, numeric
    linear on the zipf axis."""
    xvals = sweep["xvals"]
    if sweep["axis"] == "workers":
        i = xvals.index(x)
        return px0 + (px1 - px0) * i / max(1, len(xvals) - 1)
    lo, hi = min(xvals), max(xvals)
    return px0 + (px1 - px0) * (x - lo) / (hi - lo or 1)


def _esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def render_svg(path, title, sweep, ylabel, plotted):
    """Minimal dependency-free SVG line chart. plotted: [(executor, packing, xs, ys)]."""
    W, H = 840, 500
    ml, mr, mt, mb = 78, 232, 64, 64
    px0, px1, py0, py1 = ml, W - mr, mt, H - mb
    ymax = max((y for _, _, _, ys in plotted for y in ys), default=1.0)
    if ymax <= 0:
        ymax = 1.0
    ymax *= 1.08

    def ypx(v):
        return py1 - (py1 - py0) * (v / ymax)

    s = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" font-family="sans-serif">',
        f'<rect width="{W}" height="{H}" fill="white"/>',
    ]
    # title (two lines: metric, then case)
    line1, line2 = title
    s.append(f'<text x="{W/2:.0f}" y="24" text-anchor="middle" font-size="15" font-weight="bold">{_esc(line1)}</text>')
    s.append(f'<text x="{W/2:.0f}" y="44" text-anchor="middle" font-size="11" fill="#555">{_esc(line2)}</text>')
    # y gridlines + ticks
    for k in range(6):
        v = ymax * k / 5
        y = ypx(v)
        s.append(f'<line x1="{px0}" y1="{y:.1f}" x2="{px1}" y2="{y:.1f}" stroke="#e3e3e3"/>')
        s.append(f'<text x="{px0-8}" y="{y+4:.1f}" text-anchor="end" font-size="10" fill="#333">{v:.4g}</text>')
    # axes
    s.append(f'<line x1="{px0}" y1="{py0}" x2="{px0}" y2="{py1}" stroke="#333"/>')
    s.append(f'<line x1="{px0}" y1="{py1}" x2="{px1}" y2="{py1}" stroke="#333"/>')
    # x ticks
    for x in sweep["xvals"]:
        xp = _xpos(sweep, x, px0, px1)
        s.append(f'<line x1="{xp:.1f}" y1="{py1}" x2="{xp:.1f}" y2="{py1+5}" stroke="#333"/>')
        s.append(f'<text x="{xp:.1f}" y="{py1+18}" text-anchor="middle" font-size="10" fill="#333">{x:g}</text>')
    s.append(f'<text x="{(px0+px1)/2:.0f}" y="{H-18}" text-anchor="middle" font-size="11">{_esc(sweep["xlabel"])}</text>')
    s.append(f'<text x="18" y="{(py0+py1)/2:.0f}" text-anchor="middle" font-size="11" transform="rotate(-90 18 {(py0+py1)/2:.0f})">{_esc(ylabel)}</text>')
    # series
    for e, pk, xs, ys in plotted:
        color = EXECUTOR_STYLE[e][0]
        pts = " ".join(f"{_xpos(sweep, x, px0, px1):.1f},{ypx(y):.1f}" for x, y in zip(xs, ys))
        dash = ' stroke-dasharray="6 4"' if e == "serial" else ""
        s.append(f'<polyline points="{pts}" fill="none" stroke="{color}" stroke-width="2"{dash}/>')
        for x, y in zip(xs, ys):
            s.append(f'<circle cx="{_xpos(sweep, x, px0, px1):.1f}" cy="{ypx(y):.1f}" r="3" fill="{color}"/>')
    # legend
    lx, ly = px1 + 16, py0 + 6
    for e, pk, _, _ in plotted:
        color = EXECUTOR_STYLE[e][0]
        s.append(f'<line x1="{lx}" y1="{ly-4}" x2="{lx+22}" y2="{ly-4}" stroke="{color}" stroke-width="2"/>')
        s.append(f'<circle cx="{lx+11}" cy="{ly-4}" r="3" fill="{color}"/>')
        s.append(f'<text x="{lx+28}" y="{ly}" font-size="10" fill="#222">{_esc(e)} ({_esc(pk)})</text>')
        ly += 20
    s.append("</svg>")
    with open(path, "w") as fh:
        fh.write("\n".join(s))


def render_png(path, title, sweep, ylabel, plotted):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(7.6, 4.7))
    for e, pk, xs, ys in plotted:
        color, marker = EXECUTOR_STYLE[e]
        ax.plot(xs, ys, marker=marker, color=color,
                linestyle="--" if e == "serial" else "-",
                linewidth=1.8, markersize=6, label=f"{e} ({pk})")
    ax.set_xlabel(sweep["xlabel"])
    ax.set_ylabel(ylabel)
    ax.set_title(f"{title[0]}\n{title[1]}", fontsize=9)
    ax.grid(True, alpha=0.3)
    ax.legend(fontsize=7)
    if sweep["axis"] == "workers":
        ax.set_xticks(sweep["xvals"])
    ax.set_ylim(bottom=0)
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)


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

        plotted = []
        for e in EXECUTOR_ORDER:
            pk = mix[e]
            xs, ys = series(rows, e, pk, sweep, col)
            if xs:
                plotted.append((e, pk, xs, ys))
        if not plotted:
            continue

        if dry_run:
            print(f"\n[{sweep_key} | {set_key}] {mkey}  (x = {sweep['xlabel']})")
            for e, pk, xs, ys in plotted:
                pts = ", ".join(f"{x:g}:{y:.1f}" for x, y in zip(xs, ys))
                print(f"    {e:24} ({pk:12})  {pts}")
            made.append(mkey)
            continue

        title = (ylabel, f"{sweep_key}  |  {SET_TITLE[set_key]}")
        out = os.path.join(case_dir, f"{mkey}.{fmt}")
        if fmt == "png":
            render_png(out, title, sweep, ylabel, plotted)
        else:
            render_svg(out, title, sweep, ylabel, plotted)
        made.append(mkey)

    return case_dir, made


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    repo = os.path.dirname(os.path.dirname(here))
    default_csv = os.path.join(repo, "tests", "microbench", "repack_zipf_sweep.csv")

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--csv", default=default_csv, help="sweep CSV (default: %(default)s)")
    ap.add_argument("--outdir", default=None, help="output dir (default: <csv dir>/repack_sweep_plots)")
    ap.add_argument("--dry-run", action="store_true", help="print series instead of rendering (no matplotlib)")
    ap.add_argument("--format", choices=["auto", "png", "svg"], default="auto",
                    help="output format. auto = png if matplotlib is available, else svg (default)")
    args = ap.parse_args()

    if not os.path.exists(args.csv):
        sys.exit(f"csv not found: {args.csv}")
    outdir = args.outdir or os.path.join(os.path.dirname(os.path.abspath(args.csv)), "repack_sweep_plots")

    fmt = args.format
    if fmt == "auto":
        fmt = "png" if have_matplotlib() else "svg"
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
