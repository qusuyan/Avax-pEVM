#!/usr/bin/env python3
"""Plot mean utilization of voluntarily emitted (forced=0) blocks vs worker count.

Reads per-run ibp.csv files from the repack output directories (e.g.
backup/repack/cross-worker-12/ibp.csv), computes each run's mean natural-block
utilization, and renders one line per policy across worker counts.

Usage:
  python3 scripts/analysis/natural_util_plot.py \
      --repack-dir /users/squ27/avax/backup/repack \
      --policies cross-worker,cw-lazyopen75 \
      --out natural-util.pdf
"""

import argparse
import csv
import os
import re
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

# Series colors follow the chart palette used elsewhere in the investigation
# (categorical slots 1 and 2).
COLORS = {
    "cw-lazyopen75": "#2a78d6",
    "cross-worker": "#eb6834",
}
FALLBACK_COLORS = ["#1baf7a", "#eda100", "#e87ba4", "#008300", "#4a3aa7", "#e34948"]


def natural_mean_util(ibp_path):
    """Mean utilization over forced=0 rows; None when the file predates the
    forced column (old runs) or holds no natural blocks."""
    utils = []
    with open(ibp_path) as f:
        reader = csv.DictReader(f)
        if reader.fieldnames is None or "forced" not in reader.fieldnames:
            return None
        for row in reader:
            if row["forced"] == "0":
                utils.append(float(row["utilization"]))
    if not utils:
        return None
    return sum(utils) / len(utils)


def collect(repack_dir, policy):
    """(workers, mean_util) points for every <policy>-<W> run directory."""
    points = []
    pat = re.compile(re.escape(policy) + r"-(\d+)$")
    for name in os.listdir(repack_dir):
        m = pat.match(name)
        if not m:
            continue
        ibp = os.path.join(repack_dir, name, "ibp.csv")
        if not os.path.exists(ibp):
            continue
        util = natural_mean_util(ibp)
        if util is None:
            print(f"  skipping {name}: no forced column / no natural blocks", file=sys.stderr)
            continue
        points.append((int(m.group(1)), util))
    return sorted(points)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--repack-dir", default="/users/squ27/avax/backup/repack")
    ap.add_argument("--policies", default="cross-worker,cw-lazyopen75")
    ap.add_argument("--out", default="/users/squ27/avax/exec-data/seal-investigation/natural-util.pdf")
    args = ap.parse_args()

    fig, ax = plt.subplots(figsize=(6.5, 4.0))
    fallback = iter(FALLBACK_COLORS)
    all_ws = set()
    for policy in [p.strip() for p in args.policies.split(",") if p.strip()]:
        points = collect(args.repack_dir, policy)
        if not points:
            print(f"no runs found for {policy} under {args.repack_dir}", file=sys.stderr)
            continue
        ws = [p[0] for p in points]
        us = [p[1] for p in points]
        all_ws.update(ws)
        color = COLORS.get(policy) or next(fallback)
        ax.plot(ws, us, marker="o", markersize=5.5, linewidth=2, color=color,
                label=policy, zorder=3)

    ax.set_xlabel("Workers (parallel lanes)")
    ax.set_ylabel("Mean utilization (voluntary blocks)")
    ax.set_ylim(0, 1.0)
    ax.set_xticks(sorted(all_ws))
    ax.yaxis.grid(True, color="#e7e6e0", linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#63625a")
    ax.tick_params(colors="#63625a")
    ax.legend(frameon=False, loc="lower left")
    fig.tight_layout()
    fig.savefig(args.out)
    print(f"wrote {args.out}")


if __name__ == "__main__":
    main()
