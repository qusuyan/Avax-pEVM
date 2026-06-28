#!/usr/bin/env python3
"""IBP (intra-block parallelism, weighted by gas) analysis for the production-trace
repacked blocks, comparing every packing policy present in the input directory.

Input: per-block IBP CSVs named ``<policy>-<workers>-ibp.csv`` (one file per
packing policy x worker count). Each row is one repacked block with, among other
columns:

    block_index, tx_count, total_gas, longest_gas_chain, ibp_gas

IBP weighted by gas (``ibp_gas``) = total_gas / longest_gas_chain: how many times
more gas the block contains than its critical (max-gas) dependency chain, i.e. the
gas-weighted parallelism available to the executor. The packing policy (and thus the
block, and thus its IBP) differs per policy *and* per worker count, so IBP is reported
per policy per worker count.

Two packing policies appear in the production traces (others render automatically if
present):
  * ``cw-fill21k``      -- per-worker gas limit packing (a.k.a. cw_fillsender).
  * ``sequential-fill`` -- block-level gas limit packing (a.k.a. seqfill).

Produces three figures (PDF by default; --format png for raster), each from its own
self-contained function so it can be tuned independently:
  1. ibp-gas-vs-workers      -- mean ibp_gas over all blocks, vs worker count, with
                                one line per packing policy.
  2. ibp-gas-over-blocks     -- ibp_gas vs block index for a single (policy, worker) over
                                a fixed block-index window (see OVER_BLOCKS_* constants).
  3. ibp-gas-distribution    -- CDF of ibp_gas across all blocks, one panel per policy and
                                one line per worker count, showing how the whole IBP
                                distribution (not just its mean) shifts with worker count.

With --min-txns N (default 5) a second copy of all three figures, with blocks having
fewer than N transactions filtered out, is written to a min{N}txns/ subdirectory.
Styling matches scripts/analysis/repack_overhead_analysis.py.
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

# Figure style aligned with scripts/analysis/repack_overhead_analysis.py (and
# reexec_repack_analysis.py): compact, frameless legend, thin ticks. Saved at SAVE_DPI.
SAVE_DPI = 130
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
plt.rcParams["legend.handlelength"] = 1.4
plt.rcParams["legend.handletextpad"] = 0.5
plt.rcParams["legend.labelspacing"] = 0.2
plt.rcParams["legend.columnspacing"] = 1.5

# The gas-weighted IBP column and the columns needed to (re)derive it. tx_count is
# loaded too so blocks can be filtered by transaction count (--min-txns).
IBP_COLUMN = "ibp_gas"

# ``<policy>-<workers>-ibp``. The policy may itself contain digits/hyphens (e.g.
# ``cw-fill21k``); the trailing ``-<workers>-ibp`` is matched non-greedily off the end.
FILE_RE = re.compile(r"^(?P<policy>.+)-(?P<workers>\d+)-ibp$")

# Human-readable legend label per packing policy, named after its block-building
# mechanism (mirrors IBP_PACKINGS in repack_sweep_analysis.py). Unknown policies fall
# back to the raw policy string.
POLICY_LABELS = {
    "cw-fill21k": "Per-worker Gas Limit",
    "sequential-fill": "Block-level Gas Limit",
}

# (line color, marker) per policy, reused across both figures for consistency. Policies
# beyond this list cycle back through it (color) with a default marker.
POLICY_STYLE = [
    ("#1f77b4", "o"),
    ("#ff7f0e", "s"),
    ("#2ca02c", "^"),
    ("#d62728", "D"),
    ("#9467bd", "v"),
    ("#8c564b", "P"),
]

# Color per worker count, reused across policy subplots for consistency. Mirrors the
# WORKER_COLOR_CYCLE used in reexec_repack_analysis.py.
WORKER_COLOR_CYCLE = [
    "#1f77b4",
    "#ff7f0e",
    "#2ca02c",
    "#d62728",
    "#9467bd",
    "#8c564b",
]

# fig_ibp_over_blocks zooms into a single (policy, worker) IBP trace over a fixed
# block-index window. Tune these to change which case / range is shown.
OVER_BLOCKS_POLICY = "cw-fill21k"
OVER_BLOCKS_WORKERS = 8
OVER_BLOCKS_BLOCK_RANGE = (1080, 1200)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "directory",
        type=Path,
        nargs="?",
        default=Path("data/trace/ibp"),
        help="Directory containing <policy>-<workers>-ibp.csv files (default: %(default)s).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Directory to write the IBP plots (default: <directory>/analysis).",
    )
    parser.add_argument(
        "--policies",
        nargs="+",
        default=None,
        help="Restrict analysis to these packing policies (default: all found).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        nargs="+",
        default=None,
        help="Restrict the IBP distribution plot to these worker counts (default: "
        "all). The mean-vs-workers plot always uses all files; the over-blocks plot "
        "shows a single fixed case (see OVER_BLOCKS_* constants).",
    )
    parser.add_argument(
        "--format",
        choices=["pdf", "png"],
        default="pdf",
        help="Output image format (default: %(default)s).",
    )
    parser.add_argument(
        "--min-txns",
        type=int,
        default=5,
        help="Also emit a second plot set (in a min{N}txns/ subdir) with blocks "
        "having fewer than N transactions filtered out. 0 disables (default: %(default)s).",
    )
    return parser.parse_args()


def policy_label(policy: str) -> str:
    return POLICY_LABELS.get(policy, policy)


def policy_style(index: int) -> tuple[str, str]:
    return POLICY_STYLE[index % len(POLICY_STYLE)]


def _save(fig, out_dir: Path, name: str, fmt: str) -> None:
    """Write a figure to out_dir/name.fmt at SAVE_DPI and close it."""
    out_dir.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_dir / f"{name}.{fmt}", dpi=SAVE_DPI)
    plt.close(fig)


def filter_by_min_txns(
    by_policy: dict[str, dict[int, pd.DataFrame]], min_txns: int
) -> dict[str, dict[int, pd.DataFrame]]:
    """Return a copy of by_policy with blocks having fewer than min_txns
    transactions removed. Drops any (policy, workers) frame that becomes empty."""
    out: dict[str, dict[int, pd.DataFrame]] = {}
    for policy, by_workers in by_policy.items():
        kept: dict[int, pd.DataFrame] = {}
        for w, frame in by_workers.items():
            f = frame.loc[frame["tx_count"] >= min_txns] if "tx_count" in frame.columns else frame
            if not f.empty:
                kept[w] = f.reset_index(drop=True)
        if kept:
            out[policy] = kept
    return out


def load_ibp_files(
    directory: Path, only_policies: list[str] | None = None
) -> dict[str, dict[int, pd.DataFrame]]:
    """Map policy -> {worker-count -> DataFrame (sorted by block_index)} for every
    ``<policy>-<workers>-ibp.csv`` file found in ``directory``."""
    by_policy: dict[str, dict[int, pd.DataFrame]] = {}
    for path in sorted(directory.glob("*-ibp.csv")):
        match = FILE_RE.match(path.stem)
        if match is None:
            continue
        policy = match.group("policy")
        if only_policies is not None and policy not in only_policies:
            continue
        workers = int(match.group("workers"))
        frame = pd.read_csv(path, usecols=lambda c: c in {"block_index", "tx_count", IBP_COLUMN})
        if IBP_COLUMN not in frame.columns:
            raise ValueError(f"{path} is missing the '{IBP_COLUMN}' column")
        frame = frame.sort_values("block_index").reset_index(drop=True)
        by_policy.setdefault(policy, {})[workers] = frame
    if not by_policy:
        where = f"{directory}"
        if only_policies is not None:
            where += f" (filtered to policies {only_policies})"
        raise FileNotFoundError(f"no <policy>-<workers>-ibp.csv files found in {where}")
    # Sort policies by name and worker counts within each policy.
    return {
        policy: dict(sorted(by_policy[policy].items()))
        for policy in sorted(by_policy)
    }


# -----------------------------------------------------------------------------
# One self-contained function per figure (own figsize / limits / legend) so each
# can be tuned independently; only the data loaders and _save are shared.
# -----------------------------------------------------------------------------


def fig_mean_ibp_vs_workers(
    by_policy: dict[str, dict[int, pd.DataFrame]], out_dir: Path, fmt: str
) -> None:
    """Mean IBP (gas-weighted) vs worker count, one line per packing policy."""
    fig, ax = plt.subplots(figsize=(3.5, 2))
    for i, policy in enumerate(by_policy):
        by_workers = by_policy[policy]
        workers = sorted(by_workers)
        means = [float(by_workers[w][IBP_COLUMN].mean()) for w in workers]
        color, marker = policy_style(i)
        ax.plot(workers, means, color=color, marker=marker, linewidth=1.8,
                markersize=6, label=policy_label(policy))

    all_workers = sorted({w for wk in by_policy.values() for w in wk})
    # Reference line y = x (IBP equal to the worker count), as in
    # repack_sweep_analysis.py: IBP above it is parallelism the workers cannot
    # exploit; below it the workers are underutilized.
    ax.plot(all_workers, all_workers, color="#888888", linestyle=":",
            linewidth=1.5, label="# workers")
    ax.set_xticks(all_workers)
    ax.set_xlabel("worker count")
    ax.set_ylabel("Mean IBP (gas)")
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7)
    fig.tight_layout()
    _save(fig, out_dir, "ibp-gas-vs-workers", fmt)


def fig_ibp_over_blocks(
    by_policy: dict[str, dict[int, pd.DataFrame]],
    out_dir: Path,
    fmt: str,
) -> None:
    """IBP vs block index for a single (policy, worker) over a fixed block-index
    window (OVER_BLOCKS_POLICY / OVER_BLOCKS_WORKERS / OVER_BLOCKS_BLOCK_RANGE)."""
    policy, w = OVER_BLOCKS_POLICY, OVER_BLOCKS_WORKERS
    lo, hi = OVER_BLOCKS_BLOCK_RANGE
    by_workers = by_policy.get(policy)
    if by_workers is None or w not in by_workers:
        print(f"ibp-gas-over-blocks: {policy} at {w}w not present; skipping")
        return
    frame = by_workers[w]
    window = frame.loc[(frame["block_index"] >= lo) & (frame["block_index"] <= hi)]
    if window.empty:
        print(f"ibp-gas-over-blocks: no blocks in [{lo}, {hi}] for {policy} {w}w; skipping")
        return
    color, _ = policy_style(list(by_policy).index(policy))

    fig, ax = plt.subplots(figsize=(3.5, 2))
    ax.plot(window["block_index"], window[IBP_COLUMN], color=color, linewidth=1.0,
            label=f"{policy_label(policy)} {w}w")
    ax.set_xlabel("block index")
    ax.set_ylabel("IBP (gas)")
    ax.set_xlim(lo, hi)
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7)
    fig.tight_layout()
    _save(fig, out_dir, "ibp-gas-over-blocks", fmt)


def fig_ibp_distribution(
    by_policy: dict[str, dict[int, pd.DataFrame]],
    out_dir: Path,
    fmt: str,
    only_workers: list[int] | None = None,
    clip_percentile: float = 99.0,
) -> None:
    """CDF of ibp_gas across all blocks; one panel per policy (side by side, shared y)
    and one line per worker count. The x-axis is clipped at `clip_percentile` so the
    bulk stays legible despite a long high-IBP tail."""
    all_workers = sorted({w for wk in by_policy.values() for w in wk})
    colors = {w: WORKER_COLOR_CYCLE[i % len(WORKER_COLOR_CYCLE)]
              for i, w in enumerate(all_workers)}
    selected = [w for w in all_workers if only_workers is None or w in only_workers]
    if not selected:
        raise ValueError(
            f"no IBP files match --workers {only_workers}; available: {all_workers}"
        )

    # Shared x-limit so policy panels are directly comparable.
    xmax = max(
        float(np.percentile(by_policy[p][w][IBP_COLUMN], clip_percentile))
        for p in by_policy for w in selected if w in by_policy[p]
    )

    policies = list(by_policy)
    fig, axes = plt.subplots(
        1, len(policies), figsize=(2.4 * len(policies), 2.0),
        sharex=True, sharey=True, squeeze=False,
    )
    for ax, policy in zip(axes[0], policies):
        by_workers = by_policy[policy]
        for w in selected:
            if w not in by_workers:
                continue
            values = np.sort(by_workers[w][IBP_COLUMN].to_numpy())
            cdf = np.arange(1, len(values) + 1) / len(values)
            ax.plot(values, cdf, color=colors[w], linewidth=1.5, label=f"{w}w")
        ax.set_title(policy_label(policy))
        ax.set_xlabel("IBP (gas)")
        ax.set_xlim(left=0, right=xmax)
        ax.set_ylim(0, 1)
        ax.legend(fontsize=7)
    axes[0][0].set_ylabel("CDF")
    fig.tight_layout()
    _save(fig, out_dir, "ibp-gas-distribution", fmt)


def make_plots(
    by_policy: dict[str, dict[int, pd.DataFrame]],
    out_dir: Path,
    fmt: str,
    only_workers: list[int] | None,
) -> None:
    """Render the full IBP figure set for `by_policy` into out_dir."""
    out_dir.mkdir(parents=True, exist_ok=True)
    fig_mean_ibp_vs_workers(by_policy, out_dir, fmt)
    fig_ibp_over_blocks(by_policy, out_dir, fmt)
    fig_ibp_distribution(by_policy, out_dir, fmt, only_workers=only_workers)


def main() -> int:
    args = parse_args()
    if not args.directory.is_dir():
        raise FileNotFoundError(f"directory does not exist: {args.directory}")

    by_policy = load_ibp_files(args.directory, only_policies=args.policies)
    output_dir = args.output_dir or (args.directory / "analysis")

    # Full set.
    make_plots(by_policy, output_dir, args.format, args.workers)

    # Second set with small blocks filtered out, in a min{N}txns/ subdir.
    if args.min_txns > 0:
        filtered = filter_by_min_txns(by_policy, args.min_txns)
        total = sum(len(f) for wk in by_policy.values() for f in wk.values())
        kept = sum(len(f) for wk in filtered.values() for f in wk.values())
        sub = output_dir / f"min{args.min_txns}txns"
        print(
            f"Filtered set: kept {kept} of {total} blocks with >= {args.min_txns} "
            f"txns; writing plots to {sub}"
        )
        if filtered:
            make_plots(filtered, sub, args.format, args.workers)

    print(f"Wrote 3 IBP plots to {output_dir}")
    print("Mean IBP per policy per worker count:")
    for policy in by_policy:
        print(f"  {policy} ({policy_label(policy)}):")
        for w in sorted(by_policy[policy]):
            frame = by_policy[policy][w]
            print(
                f"    {w}w: mean={frame[IBP_COLUMN].mean():.4f}  "
                f"(blocks={len(frame)})"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
