#!/usr/bin/env python3
"""IBP (intra-block parallelism, weighted by gas) analysis for the filler
ablation of the production-trace repacked blocks: IBP over *filler ratio* at a
fixed worker count and batch size, comparing every packing policy present in the
input directory.

Companion to repack_ibp_analysis.py, which plots IBP over worker count. Here the
worker count and batch size are fixed across the input files and the swept
variable is the filler ratio: the supply of synthetic filler transactions the
builder may draw on, as a multiple of the stream's gas (repack.sh
--filler-control ratio --filler-p <ratio>). Under cw-lazyopen75 most blocks are
forced out mostly empty at the batch boundary; fillers top those blocks up, and
this study measures how much IBP that recovers.

Input: per-block IBP CSVs named
``<policy>-<workers>-batch-<batch>-filler-<ratio>.csv`` (one file per packing
policy x filler ratio) plus, for policies that were not swept,
``<policy>-<workers>-batch-<batch>.csv``. A policy with a single unswept file
(sequential-fill: its blocks are full with or without fillers, so the sweep would
be flat) is drawn as a constant line across the whole filler-ratio range. One
worker count is analysed per run, chosen with --workers; when the directory holds
files for a single worker count it is picked automatically, otherwise --workers is
required. Plots go to <directory>/analysis/<workers>w by default so sweeps at
different worker counts do not overwrite each other.
Each row is one repacked block with, among other columns:

    block_index, tx_count, total_gas, longest_gas_chain, ibp_gas, forced,
    filler_tx_count, filler_gas

IBP weighted by gas (``ibp_gas``) = total_gas / longest_gas_chain, as in
repack_ibp_analysis.py; total_gas includes filler gas, i.e. IBP is what the
executor sees. The policy labels, colors and markers and the shared legend strip
are imported from repack_ibp_analysis.py so the two figure sets read identically.

Forced blocks (forced=1) are part of the mechanism under study here -- a block is
forced when a source block leaves the sliding window with transactions still
pending, and fillers exist precisely to top such blocks up -- so every block in
each file is kept after the --warmup-rows head: no --voluntary-only mode.

Produces three figures (PDF by default; --format png for raster, pgf for the paper):
  1. ibp-gas-vs-filler       -- mean ibp_gas over all blocks vs filler ratio, one
                                line per swept packing policy. Each sweep stops at
                                the smallest ratio at which every block is full, so
                                the line continues dotted from its last point to
                                the right edge: higher ratios would not change the
                                result. Unswept policies are horizontal lines; a
                                dashed gray reference marks the fixed worker count.
  2. ibp-gas-distribution    -- CDF of ibp_gas across all blocks, one panel per
                                policy and one line per filler ratio.
  3. ibp-policy-legend       -- the legend strip shared with repack_ibp_analysis.py.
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

# Shared with the worker-count IBP analysis: importing it also applies the common
# rcParams styling at module load.
from repack_ibp_analysis import (
    CHAIN_COLUMN,
    DEFAULT_WARMUP_ROWS,
    IBP_COLUMN,
    run_ibp,
    _save,
    fig_policy_legend,
    policy_label,
    policy_sort_key,
    policy_style,
)

# ``<policy>-<workers>-batch-<batch>[-filler-<ratio>]``. The policy may itself
# contain digits/hyphens (e.g. ``cw-lazyopen75``); the trailing part is matched
# off the end. A file without the ``-filler-<ratio>`` suffix is an unswept run
# (no fillers) and is plotted as a constant across the filler-ratio range.
FILE_RE = re.compile(
    r"^(?P<policy>.+)-(?P<workers>\d+)-batch-(?P<batch>\d+)"
    r"(?:-filler-(?P<filler>\d+(?:\.\d+)?))?$"
)

# Key under which an unswept (no ``-filler-`` suffix) file is stored in a
# policy's {filler ratio -> frame} map.
CONSTANT = None

# Matplotlib colormap sampled once per filler ratio in the distribution figure,
# so the ratio ordering reads as a gradient.
FILLER_COLORMAP = "viridis"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "directory",
        type=Path,
        nargs="?",
        default=Path("data/trace/ibp-abl"),
        help="Directory containing <policy>-<workers>-batch-<batch>[-filler-<ratio>].csv "
        "files (default: %(default)s).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Directory to write the IBP plots (default: "
        "<directory>/analysis/<workers>w).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Worker count of the filler sweep to analyse, i.e. the <workers> "
        "part of the file names (default: the only worker count present; "
        "required when the directory holds several).",
    )
    parser.add_argument(
        "--policies",
        nargs="+",
        default=None,
        help="Restrict analysis to these packing policies (default: all found).",
    )
    parser.add_argument(
        "--fillers",
        type=float,
        nargs="+",
        default=None,
        help="Restrict the IBP distribution plot to these filler ratios (default: "
        "all). The IBP-vs-filler plot always uses all files.",
    )
    parser.add_argument(
        "--warmup-rows",
        type=int,
        default=DEFAULT_WARMUP_ROWS,
        help="Initial blocks (in block_index order) skipped from each file, as the "
        "throughput analysis skips them (default: %(default)s).",
    )
    parser.add_argument(
        "--format",
        choices=["pdf", "png", "pgf"],
        default="pdf",
        help="Output image format (default: %(default)s).",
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


def filler_label(ratio: float | None) -> str:
    """Legend/report label for a filler ratio; an unswept file ran without fillers."""
    return "none" if ratio is CONSTANT else f"{ratio:g}"


def swept_ratios(by_policy: dict[str, dict[float | None, pd.DataFrame]]) -> list[float]:
    """Every filler ratio that appears in any swept policy, ascending."""
    return sorted({r for bf in by_policy.values() for r in bf if r is not CONSTANT})


def load_ibp_files(
    directory: Path,
    only_policies: list[str] | None = None,
    only_workers: int | None = None,
    warmup_rows: int = DEFAULT_WARMUP_ROWS,
) -> tuple[dict[str, dict[float | None, pd.DataFrame]], int, int]:
    """Map policy -> {filler ratio -> DataFrame (sorted by block_index, every
    block after the first ``warmup_rows`` kept)} for every matching file found in ``directory`` at worker
    count ``only_workers``, plus that worker count and the (single) batch size.
    An unswept file (no ``-filler-`` suffix) is stored under the CONSTANT key.
    With ``only_workers`` None the directory must hold a single worker count,
    which is used; otherwise the available counts are reported."""
    matches = []
    available: dict[int, list[str]] = {}
    for path in sorted(directory.glob("*.csv")):
        match = FILE_RE.match(path.stem)
        if match is None:
            continue
        policy = match.group("policy")
        if only_policies is not None and policy not in only_policies:
            continue
        workers = int(match.group("workers"))
        available.setdefault(workers, []).append(path.name)
        filler = match.group("filler")
        ratio = CONSTANT if filler is None else float(filler)
        matches.append((path, policy, workers, int(match.group("batch")), ratio))
    where = f"{directory}"
    if only_policies is not None:
        where += f" (filtered to policies {only_policies})"
    if not matches:
        raise FileNotFoundError(
            f"no <policy>-<workers>-batch-<batch>[-filler-<ratio>].csv files found in {where}"
        )
    if only_workers is None:
        if len(available) != 1:
            raise ValueError(
                f"{where} holds filler sweeps at several worker counts "
                f"({', '.join(f'{w}w' for w in sorted(available))}); "
                "pick one with --workers"
            )
        (only_workers,) = available
    elif only_workers not in available:
        raise FileNotFoundError(
            f"no files at {only_workers}w in {where}; available: "
            + ", ".join(f"{w}w" for w in sorted(available))
        )

    batches = sorted({b for _, _, w, b, _ in matches if w == only_workers})
    if len(batches) != 1:
        raise ValueError(
            f"files at {only_workers}w in {where} mix batch sizes {batches}; the "
            "filler sweep expects a single batch size per worker count"
        )
    (batch,) = batches

    by_policy: dict[str, dict[float | None, pd.DataFrame]] = {}
    for path, policy, workers, _, ratio in matches:
        if workers != only_workers:
            continue
        frame = pd.read_csv(
            path,
            usecols=lambda c: c in {
                "block_index", "tx_count", "total_gas", "forced", IBP_COLUMN,
                CHAIN_COLUMN, "filler_tx_count", "filler_gas",
            },
        )
        if IBP_COLUMN not in frame.columns:
            raise ValueError(f"{path} is missing the '{IBP_COLUMN}' column")
        frame = frame.sort_values("block_index").iloc[warmup_rows:].reset_index(drop=True)
        if frame.empty:
            print(f"{path.name}: no blocks; skipping file")
            continue
        if ratio in by_policy.setdefault(policy, {}):
            raise ValueError(
                f"{path.name}: duplicate filler ratio {filler_label(ratio)} for {policy}"
            )
        by_policy[policy][ratio] = frame
    if not by_policy:
        raise FileNotFoundError(
            f"every file at {only_workers}w in {where} was empty"
        )
    for policy, by_filler in by_policy.items():
        if CONSTANT in by_filler and len(by_filler) > 1:
            raise ValueError(
                f"{policy} at {only_workers}w has both an unswept file and "
                "filler-ratio files; expected one or the other"
            )
    # Order policies by the canonical POLICY_ORDER and ratios within each policy
    # (the CONSTANT key, if present, is a policy's only entry).
    ordered = {
        policy: dict(sorted(by_policy[policy].items(), key=lambda kv: (kv[0] is not CONSTANT, kv[0] or 0.0)))
        for policy in sorted(by_policy, key=policy_sort_key)
    }
    return ordered, only_workers, batch


# -----------------------------------------------------------------------------
# One self-contained function per figure, as in repack_ibp_analysis.py.
# -----------------------------------------------------------------------------


def fig_mean_ibp_vs_filler(
    by_policy: dict[str, dict[float | None, pd.DataFrame]],
    workers: int,
    out_dir: Path,
    fmt: str,
) -> None:
    """Run IBP (see run_ibp in repack_ibp_analysis.py) vs filler ratio, one line per swept packing policy,
    continued dotted from its last point to the right edge (the sweep stops once
    every block is full, so higher ratios would give the same result); unswept
    policies (sequential-fill) as a horizontal line in their own color spanning
    the axis; a dashed gray reference at the fixed worker count."""
    fig, ax = plt.subplots(figsize=(1.875, 1.0))
    ratios = swept_ratios(by_policy)
    if not ratios:
        raise ValueError("no swept policy (no -filler-<ratio> files); nothing to plot on x")
    span = ratios[-1] - ratios[0]
    pad = 0.05 * span if span > 0 else 0.1
    # Room on the right for the saturation extension past the last data point.
    x_left, x_right = ratios[0] - pad, ratios[-1] + (0.2 * span if span > 0 else 0.4)

    ymax = float(workers)
    for i, policy in enumerate(by_policy):
        by_filler = by_policy[policy]
        color, marker = policy_style(policy, i)
        if CONSTANT in by_filler:
            mean = run_ibp(by_filler[CONSTANT])
            ymax = max(ymax, mean)
            ax.hlines(mean, x_left, x_right, color=color, linestyle="-",
                      label=policy_label(policy))
            continue
        xs = sorted(by_filler)
        means = [run_ibp(by_filler[r]) for r in xs]
        ymax = max(ymax, max(means))
        ax.plot(xs, means, color=color, marker=marker, label=policy_label(policy))
        # Saturation: all blocks are full at the last ratio, so the mean stays
        # put for any higher ratio.
        ax.hlines(means[-1], xs[-1], x_right, color=color, linestyle="-")

    # Reference line y = workers (IBP equal to the fixed worker count): IBP
    # above it is parallelism the workers cannot exploit; below it the workers
    # are underutilized.
    ax.axhline(workers, color="#888888", linestyle="--", label="# workers")
    ax.set_xlim(x_left, x_right)
    ax.set_xlabel("Filler Pool ($\\times$)", labelpad=0)
    ax.set_ylabel("IBP", labelpad=0)
    # Headroom above both the reference line and the highest mean so neither
    # sits on the top of the axes.
    ax.set_ylim(0, 1.15 * ymax)
    plt.subplots_adjust(left=0.165, right=0.99, top=0.99, bottom=0.27)
    _save(fig, out_dir, "ibp-gas-vs-filler", fmt)


def fig_ibp_distribution(
    by_policy: dict[str, dict[float | None, pd.DataFrame]],
    out_dir: Path,
    fmt: str,
    only_fillers: list[float] | None = None,
    clip_percentile: float = 99.0,
) -> None:
    """CDF of ibp_gas across all blocks; one panel per policy (side by side, shared y)
    and one line per filler ratio, colored along FILLER_COLORMAP in ratio order. An
    unswept policy draws its single file in the policy's own color. The x-axis is
    clipped at `clip_percentile` so the bulk stays legible despite a long high-IBP
    tail."""
    ratios = swept_ratios(by_policy)
    selected = [r for r in ratios if only_fillers is None or any(np.isclose(r, f) for f in only_fillers)]
    if ratios and not selected:
        raise ValueError(
            f"no IBP files match --fillers {only_fillers}; available: {ratios}"
        )
    cmap = plt.get_cmap(FILLER_COLORMAP)
    colors = {r: cmap(x) for r, x in zip(selected, np.linspace(0, 0.9, len(selected)))}

    def frames(policy: str):
        by_filler = by_policy[policy]
        if CONSTANT in by_filler:
            return [(CONSTANT, by_filler[CONSTANT])]
        return [(r, by_filler[r]) for r in selected if r in by_filler]

    # Shared x-limit so policy panels are directly comparable.
    xmax = max(
        float(np.percentile(frame[IBP_COLUMN], clip_percentile))
        for p in by_policy for _, frame in frames(p)
    )

    policies = list(by_policy)
    fig, axes = plt.subplots(
        1, len(policies), figsize=(2.4 * len(policies), 2.0),
        sharex=True, sharey=True, squeeze=False,
    )
    for i, (ax, policy) in enumerate(zip(axes[0], policies)):
        for r, frame in frames(policy):
            values = np.sort(frame[IBP_COLUMN].to_numpy())
            cdf = np.arange(1, len(values) + 1) / len(values)
            color = policy_style(policy, i)[0] if r is CONSTANT else colors[r]
            ax.plot(values, cdf, color=color, label=filler_label(r))
        ax.set_title(policy_label(policy))
        ax.set_xlabel("IBP (gas)")
        ax.set_xlim(left=0, right=xmax)
        ax.set_ylim(0, 1)
        if ax.get_legend_handles_labels()[0]:
            ax.legend(fontsize=7, title="filler", title_fontsize=7)
    axes[0][0].set_ylabel("CDF")
    fig.tight_layout()
    _save(fig, out_dir, "ibp-gas-distribution", fmt)


def make_plots(
    by_policy: dict[str, dict[float | None, pd.DataFrame]],
    workers: int,
    out_dir: Path,
    fmt: str,
    only_fillers: list[float] | None,
) -> None:
    """Render the full IBP figure set for `by_policy` into out_dir."""
    out_dir.mkdir(parents=True, exist_ok=True)
    fig_policy_legend(by_policy, out_dir, fmt)
    fig_mean_ibp_vs_filler(by_policy, workers, out_dir, fmt)
    fig_ibp_distribution(by_policy, out_dir, fmt, only_fillers=only_fillers)


def main() -> int:
    args = parse_args()
    if not args.directory.is_dir():
        raise FileNotFoundError(f"directory does not exist: {args.directory}")

    by_policy, workers, batch = load_ibp_files(
        args.directory, only_policies=args.policies, only_workers=args.workers,
        warmup_rows=args.warmup_rows,
    )
    output_dir = args.output_dir or (args.directory / "analysis" / f"{workers}w")
    make_plots(by_policy, workers, output_dir, args.format, args.fillers)

    print(
        f"Wrote 3 IBP plots to {output_dir} (workers fixed at {workers}, "
        f"batch size {batch})"
    )
    print("IBP per policy per filler ratio (sum gas / sum heaviest chain):")
    for policy in by_policy:
        print(f"  {policy} ({policy_label(policy)}):")
        for r, frame in by_policy[policy].items():
            extra = ""
            if "filler_gas" in frame.columns and "total_gas" in frame.columns:
                total = float(frame["total_gas"].sum())
                if total > 0:
                    extra = f"  filler_gas/total_gas={float(frame['filler_gas'].sum()) / total:.3f}"
            print(
                f"    filler {filler_label(r)}: ibp={run_ibp(frame):.4f}  "
                f"(blocks={len(frame)}){extra}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
