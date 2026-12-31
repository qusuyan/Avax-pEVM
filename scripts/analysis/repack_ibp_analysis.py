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
  * ``cw-lazyopen75``   -- per-worker gas limit packing (a.k.a. cw_lazyopen75).
  * ``sequential-fill`` -- block-level gas limit packing (a.k.a. seqfill).

Produces four figures (PDF by default; --format png for raster), each from its own
self-contained function so it can be tuned independently:
  1. ibp-gas-vs-workers      -- run IBP vs worker count, with one line per packing
                                policy. The run IBP is sum(total_gas) /
                                sum(longest_gas_chain) over the blocks: the speedup an
                                ideal executor reaches over the whole run, the IBP
                                counterpart of aggregate throughput (total work over
                                total time).
  1b. gas-per-block-vs-workers -- mean total_gas per block, in units of the per-worker
                                gas limit, vs worker count, with one line per packing
                                policy (same layout as 1, so the two sit side by side).
  2. ibp-gas-over-blocks     -- ibp_gas vs block index for a single (policy, worker) over
                                a fixed block-index window (see OVER_BLOCKS_* constants).
  3. ibp-gas-distribution    -- CDF of ibp_gas across all blocks, one panel per policy and
                                one line per worker count, showing how the whole IBP
                                distribution (not just its mean) shifts with worker count.

With --voluntary-only a second copy of all three figures, restricted to blocks the
packer emitted voluntarily (forced=0 in the IBP metadata), is written to a voluntary/
subdirectory; sequential-fill blocks are always treated as voluntarily emitted (their
IBP files carry no `forced` column). Styling matches
scripts/analysis/repack_overhead_analysis.py.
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
from matplotlib.lines import Line2D
from matplotlib.ticker import MultipleLocator

# Figure style aligned with scripts/analysis/repack_overhead_analysis.py (and
# reexec_repack_analysis.py): compact, frameless legend, thin ticks. Saved at SAVE_DPI.
SAVE_DPI = 300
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
plt.rcParams["legend.handlelength"] = 1.4
plt.rcParams["legend.handletextpad"] = 0.5
plt.rcParams["legend.labelspacing"] = 0.2
plt.rcParams["legend.columnspacing"] = 1.5
plt.rcParams['axes.spines.top'] = False
plt.rcParams['axes.spines.right'] = False

# The gas-weighted IBP column. `forced` is loaded too so --voluntary-only can keep
# only blocks the packer emitted voluntarily (forced=0); tx_count and total_gas feed
# the printed left-out fractions under --voluntary-only.
IBP_COLUMN = "ibp_gas"
CHAIN_COLUMN = "longest_gas_chain"
# Blocks skipped at the head of each run (in block_index order), matching the
# warm-up rows reexec_repack_analysis.py drops from the benchmark CSVs, so the
# IBP and throughput figures cover the same blocks.
DEFAULT_WARMUP_ROWS = 50


def run_ibp(frame: pd.DataFrame) -> float:
    """IBP of a set of blocks: total gas over total heaviest-chain gas, i.e. the
    per-block IBPs weighted by each block's heaviest chain, which is the speedup an
    ideal executor reaches over the whole run."""
    return float(frame[GAS_COLUMN].sum()) / float(frame[CHAIN_COLUMN].sum())
# Per-block columns summed for the --voluntary-only left-out report: (column, label).
LEFT_OUT_COLUMNS = (("tx_count", "txns"), ("total_gas", "gas"))
# Per-block gas column, and the per-worker gas limit the blocks were repacked with
# (-gas-limit in tests/repack/repack.sh). The block-level policy's limit is this
# times the worker count, so a block's gas divided by it is the number of workers'
# budgets the block fills: directly comparable with the worker count and with IBP.
GAS_COLUMN = "total_gas"
PER_WORKER_GAS_LIMIT = 20_000_000

# ``<policy>-<workers>-ibp``. The policy may itself contain digits/hyphens (e.g.
# ``cw-lazyopen75``); the trailing ``-<workers>-ibp`` is matched non-greedily off the end.
FILE_RE = re.compile(r"^(?P<policy>.+)-(?P<workers>\d+)-ibp$")

# Human-readable legend label per packing policy, named after its block-building
# mechanism (mirrors IBP_PACKINGS in repack_sweep_analysis.py). Unknown policies fall
# back to the raw policy string.
POLICY_LABELS = {
    "cw-lazyopen75": "Per-worker",
    "sequential-fill": "Block-level",
}

# Canonical plotting/legend/panel order for the packing policies, matching IBP_PACKINGS
# in repack_sweep_analysis.py (Block-level Gas Limit before Per-worker Gas Limit) so the
# policies appear in the same order across every figure. Policies not listed here are
# ordered after these, alphabetically.
POLICY_ORDER = ("sequential-fill", "cw-lazyopen75")

# Fixed (line color, marker) per packing policy, so a policy renders in ONE identity in
# every figure regardless of how many policies are present or their sort order -- the
# per-series analog of the fixed per-executor identity in reexec_repack_analysis.py.
# Deliberately DISJOINT from the executor palette (blue/green/orange/red/purple with
# o/s/^/D/v/P markers in reexec_repack_analysis.py / repack_sweep_analysis.py /
# microbench_analysis.py) so a packing-policy line can never be mistaken for an
# executor line: Block-level Gas Limit is teal+X, Per-worker Gas Limit is
# magenta+pentagon.
# Kept in sync with PACKING_STYLE in repack_sweep_analysis.py so a policy reads the
# same across the synthetic-sweep and production-trace IBP figures.
POLICY_STYLE = {
    "sequential-fill": ("tab:cyan", "X"),  # Block-level Gas Limit
    "cw-lazyopen75": ("tab:brown", "p"),       # Per-worker Gas Limit
}
# Distinct (color, marker) pairs for any policy not named in POLICY_STYLE, assigned by
# first-seen position. Kept clear of the fixed policy colors above AND of the executor
# palette.
POLICY_STYLE_FALLBACK = [
    ("#bcbd22", "h"),
    ("#8c564b", "<"),
    ("#7f7f7f", ">"),
    ("#9edae5", "*"),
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
OVER_BLOCKS_POLICY = "cw-lazyopen75"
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
        "all). The IBP-vs-workers plot always uses all files; the over-blocks plot "
        "shows a single fixed case (see OVER_BLOCKS_* constants).",
    )
    parser.add_argument(
        "--format",
        choices=["pdf", "png", "pgf"],
        default="pdf",
        help="Output image format (default: %(default)s).",
    )
    parser.add_argument(
        "--warmup-rows",
        type=int,
        default=DEFAULT_WARMUP_ROWS,
        help="Initial blocks (in block_index order) skipped from each file, as the "
        "throughput analysis skips them (default: %(default)s).",
    )
    parser.add_argument(
        "--voluntary-only",
        action="store_true",
        help="Also emit a second plot set (in a voluntary/ subdir) restricted to "
        "blocks the packer emitted voluntarily -- i.e. forced=0 in the IBP "
        "metadata. Blocks forced out at a batch boundary (forced=1) are skipped. "
        "sequential-fill blocks are always treated as voluntarily emitted.",
    )
    args = parser.parse_args()
    if args.format == "pgf":
        matplotlib.use("pgf")
        matplotlib.rcParams.update({
            "pgf.texsystem": "pdflatex",    # Use pdflatex, xelatex, or lualatex
            "font.family": "serif",         # Match document font family
            "text.usetex": True,            # Process text/math via LaTeX
            "pgf.rcfonts": False,           # Prevent Matplotlib from forcing its own fonts
        })
    return args


def policy_label(policy: str) -> str:
    return POLICY_LABELS.get(policy, policy)


def policy_sort_key(policy: str) -> tuple[int, object]:
    """Sort key placing known policies in POLICY_ORDER, then unknown ones alphabetically."""
    if policy in POLICY_ORDER:
        return (0, POLICY_ORDER.index(policy))
    return (1, policy)


def policy_style(policy: str, index: int = 0) -> tuple[str, str]:
    """Fixed (color, marker) for a known packing policy; policies not in POLICY_STYLE
    fall back to POLICY_STYLE_FALLBACK by first-seen position (``index``)."""
    if policy in POLICY_STYLE:
        return POLICY_STYLE[policy]
    return POLICY_STYLE_FALLBACK[index % len(POLICY_STYLE_FALLBACK)]


def _save(fig, out_dir: Path, name: str, fmt: str) -> None:
    """Write a figure to out_dir/name.fmt at SAVE_DPI and close it."""
    out_dir.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_dir / f"{name}.{fmt}", dpi=SAVE_DPI)
    plt.close(fig)


def filter_voluntary(
    by_policy: dict[str, dict[int, pd.DataFrame]]
) -> dict[str, dict[int, pd.DataFrame]]:
    """Return a copy of by_policy keeping only voluntarily-emitted blocks (forced=0).
    Blocks the packer was forced to cut (forced=1, e.g. batch-boundary tail blocks
    that ran out of transactions) are dropped. A (policy, workers) frame with no
    voluntary blocks at all falls back to its first block (with a warning) so the
    configuration still appears in the voluntary figures. Only a frame whose IBP
    file carries no `forced` column (older sequential-fill IBP files don't
    instrument forced emission) passes through unfiltered, with a note."""
    out: dict[str, dict[int, pd.DataFrame]] = {}
    for policy, by_workers in by_policy.items():
        kept: dict[int, pd.DataFrame] = {}
        for w, frame in by_workers.items():
            if "forced" not in frame.columns:
                print(
                    f"Note: {policy} at {w}w has no 'forced' column; treating "
                    "all its blocks as voluntarily emitted."
                )
                kept[w] = frame
                continue
            f = frame.loc[frame["forced"] == 0]
            if f.empty:
                print(
                    f"WARNING: {policy} at {w}w has no voluntarily-emitted "
                    "blocks; including its first block in the voluntary "
                    "figures instead."
                )
                f = frame.iloc[[0]]
            kept[w] = f.reset_index(drop=True)
        if kept:
            out[policy] = kept
    return out


def load_ibp_files(
    directory: Path,
    only_policies: list[str] | None = None,
    warmup_rows: int = DEFAULT_WARMUP_ROWS,
) -> dict[str, dict[int, pd.DataFrame]]:
    """Map policy -> {worker-count -> DataFrame (sorted by block_index, first
    ``warmup_rows`` blocks dropped)} for every ``<policy>-<workers>-ibp.csv`` file
    found in ``directory``."""
    by_policy: dict[str, dict[int, pd.DataFrame]] = {}
    for path in sorted(directory.glob("*-ibp.csv")):
        match = FILE_RE.match(path.stem)
        if match is None:
            continue
        policy = match.group("policy")
        if only_policies is not None and policy not in only_policies:
            continue
        workers = int(match.group("workers"))
        frame = pd.read_csv(
            path,
            usecols=lambda c: c in {"block_index", "tx_count", "total_gas", "forced", IBP_COLUMN, CHAIN_COLUMN},
        )
        if IBP_COLUMN not in frame.columns:
            raise ValueError(f"{path} is missing the '{IBP_COLUMN}' column")
        frame = frame.sort_values("block_index").iloc[warmup_rows:].reset_index(drop=True)
        by_policy.setdefault(policy, {})[workers] = frame
    if not by_policy:
        where = f"{directory}"
        if only_policies is not None:
            where += f" (filtered to policies {only_policies})"
        raise FileNotFoundError(f"no <policy>-<workers>-ibp.csv files found in {where}")
    # Order policies by the canonical POLICY_ORDER and worker counts within each policy.
    return {
        policy: dict(sorted(by_policy[policy].items()))
        for policy in sorted(by_policy, key=policy_sort_key)
    }


# -----------------------------------------------------------------------------
# One self-contained function per figure (own figsize / limits / legend) so each
# can be tuned independently; only the data loaders and _save are shared.
# -----------------------------------------------------------------------------


def fig_policy_legend(
    by_policy: dict[str, dict[int, pd.DataFrame]], out_dir: Path, fmt: str
) -> None:
    """Standalone legend-only strip shared by the IBP figures (which carry no
    in-plot policy legend to save space): one marked-line entry per packing
    policy present, plus the dashed 'Workers' reference line of the
    mean-IBP-vs-workers figure."""
    handles = []
    for i, policy in enumerate(by_policy):
        color, marker = policy_style(policy, i)
        handles.append(Line2D([], [], color=color, marker=marker, label=policy_label(policy)))
    handles.append(Line2D([], [], color="#888888", linestyle="--", label="Workers"))
    fig = plt.figure(figsize=(2.5, 0.1))
    # loc="lower center" + bbox_to_anchor pins the legend's lower-center to the
    # anchor. borderaxespad=0 keeps the pin exact: the default pad would nudge
    # the legend up, clipping its top (only the legend's own padding may
    # overflow the figure bounds).
    fig.legend(handles=handles, loc="lower center", bbox_to_anchor=(0.53, -0.6),
               ncol=len(handles), handletextpad=0.2, handlelength=1.1, columnspacing=0.8, borderaxespad=0)
    _save(fig, out_dir, "ibp-policy-legend", fmt)


def column_totals(
    by_policy: dict[str, dict[int, pd.DataFrame]]
) -> dict[str, dict[int, dict[str, int]]]:
    """policy -> {workers -> {column -> sum over every block in the frame}} for
    each column in LEFT_OUT_COLUMNS."""
    return {
        policy: {
            w: {col: int(frame[col].sum()) for col, _ in LEFT_OUT_COLUMNS}
            for w, frame in by_workers.items()
        }
        for policy, by_workers in by_policy.items()
    }


def left_out_fraction(included: int, total: int) -> float:
    """Share of `total` not in `included`; NaN when there is no total."""
    return 1 - included / total if total else float("nan")


def fig_mean_ibp_vs_workers(
    by_policy: dict[str, dict[int, pd.DataFrame]],
    out_dir: Path,
    fmt: str,
) -> None:
    """Run IBP (see run_ibp) vs worker count, one line per packing policy, with
    the dashed y = x reference (IBP equal to the worker count)."""
    fig, ax = plt.subplots(figsize=(1.875, 1.0))
    all_workers = sorted({w for wk in by_policy.values() for w in wk})

    for i, policy in enumerate(by_policy):
        by_workers = by_policy[policy]
        workers = sorted(by_workers)
        means = [run_ibp(by_workers[w]) for w in workers]
        color, marker = policy_style(policy, i)
        ax.plot(workers, means, color=color, marker=marker, label=policy_label(policy))

    # Reference line y = x (IBP equal to the worker count), as in
    # repack_sweep_analysis.py: IBP above it is parallelism the workers cannot
    # exploit; below it the workers are underutilized.
    ax.plot(all_workers, all_workers, color="#888888", linestyle="--", label="# workers")
    ax.set_xticks([1, 4, 8, 12, 16])
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel("IBP", labelpad=0)
    ax.set_ylim(bottom=0)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, "ibp-gas-vs-workers", fmt)


def fig_mean_gas_vs_workers(
    by_policy: dict[str, dict[int, pd.DataFrame]],
    out_dir: Path,
    fmt: str,
) -> None:
    """Mean gas per block, in units of the per-worker gas limit
    (PER_WORKER_GAS_LIMIT), vs worker count, one line per packing policy. The
    dashed y = x reference is the block's gas budget: one per-worker limit per
    worker, which is also the block-level policy's limit. Same layout, ticks and
    reference line as fig_mean_ibp_vs_workers so the two panels sit side by side
    under the shared policy legend (whose dashed entry reads 'Workers')."""
    fig, ax = plt.subplots(figsize=(1.875, 1.0))
    all_workers = sorted({w for wk in by_policy.values() for w in wk})

    for i, policy in enumerate(by_policy):
        by_workers = by_policy[policy]
        workers = sorted(by_workers)
        means = [
            float(by_workers[w][GAS_COLUMN].mean()) / PER_WORKER_GAS_LIMIT
            for w in workers
        ]
        color, marker = policy_style(policy, i)
        ax.plot(workers, means, color=color, marker=marker, label=policy_label(policy))

    ax.plot(all_workers, all_workers, color="#888888", linestyle="--", label="# workers")
    ax.set_xticks([1, 4, 8, 12, 16])
    ax.set_xlabel("Workers", labelpad=0)
    ax.set_ylabel("Gas ($\\times\\Gamma$)", labelpad=0)
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_locator(MultipleLocator(5))
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, "gas-per-block-vs-workers", fmt)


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
    color, _ = policy_style(policy, list(by_policy).index(policy))

    fig, ax = plt.subplots(figsize=(2.5, 1.2))
    ax.plot(window["block_index"], window[IBP_COLUMN], color=color,
            label=f"{policy_label(policy)} {w}w")
    ax.set_xlabel("block index")
    ax.set_ylabel("IBP (gas)")
    ax.set_xlim(lo, hi)
    ax.set_ylim(bottom=0)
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
            ax.plot(values, cdf, color=colors[w], label=f"{w}w")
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
    fig_policy_legend(by_policy, out_dir, fmt)
    fig_mean_ibp_vs_workers(by_policy, out_dir, fmt)
    fig_mean_gas_vs_workers(by_policy, out_dir, fmt)
    fig_ibp_over_blocks(by_policy, out_dir, fmt)
    fig_ibp_distribution(by_policy, out_dir, fmt, only_workers=only_workers)


def main() -> int:
    args = parse_args()
    if not args.directory.is_dir():
        raise FileNotFoundError(f"directory does not exist: {args.directory}")

    by_policy = load_ibp_files(
        args.directory, only_policies=args.policies, warmup_rows=args.warmup_rows
    )
    output_dir = args.output_dir or (args.directory / "analysis")

    # Full set.
    make_plots(by_policy, output_dir, args.format, args.workers)

    # Second set restricted to voluntarily-emitted blocks (forced=0), in a
    # voluntary/ subdir.
    if args.voluntary_only:
        filtered = filter_voluntary(by_policy)
        total = sum(len(f) for wk in by_policy.values() for f in wk.values())
        kept = sum(len(f) for wk in filtered.values() for f in wk.values())
        sub = output_dir / "voluntary"
        print(
            f"Voluntary-only set: kept {kept} of {total} voluntarily-emitted "
            f"(forced=0) blocks; writing plots to {sub}"
        )
        if filtered:
            make_plots(filtered, sub, args.format, args.workers)
            # Report what the forced-block filter drops: tx_count and total_gas
            # of the filtered set against the sums over every loaded block.
            totals = column_totals(by_policy)
            labels = "/".join(label for _, label in LEFT_OUT_COLUMNS)
            print(f"Voluntary-only left-out fraction ({labels}) per policy per worker count:")
            for policy in filtered:
                fracs = "  ".join(
                    f"{w}w=" + "/".join(
                        f"{left_out_fraction(int(frame[col].sum()), totals[policy][w][col]):.3f}"
                        for col, _ in LEFT_OUT_COLUMNS
                    )
                    for w, frame in sorted(filtered[policy].items())
                )
                print(f"  {policy} ({policy_label(policy)}): {fracs}")

    print(f"Wrote 4 IBP plots to {output_dir}")
    print("IBP per policy per worker count (all blocks; sum gas / sum heaviest chain):")
    for policy in by_policy:
        print(f"  {policy} ({policy_label(policy)}):")
        for w in sorted(by_policy[policy]):
            frame = by_policy[policy][w]
            print(
                f"    {w}w: ibp={run_ibp(frame):.4f}  (blocks={len(frame)})"
            )
    # Mean gas per block over every block (forced ones included), and the share of
    # the block's gas budget (workers x PER_WORKER_GAS_LIMIT) it fills.
    print("Mean gas per block per policy per worker count (all blocks):")
    for policy in by_policy:
        print(f"  {policy} ({policy_label(policy)}):")
        for w in sorted(by_policy[policy]):
            mean_gas = float(by_policy[policy][w][GAS_COLUMN].mean())
            print(
                f"    {w}w: mean={mean_gas / 1e6:.1f}M  "
                f"({mean_gas / (w * PER_WORKER_GAS_LIMIT):.1%} of budget)"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
