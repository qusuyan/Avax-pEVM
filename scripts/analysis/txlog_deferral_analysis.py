#!/usr/bin/env python3
"""Transaction deferral (block_height - arrival_height) histogram from a repacker
txlog.

Input is a txlog CSV written by the repacker (tests/repack/repack.sh --txlog; one
row per packed source transaction) with, among other columns:

    arrival_height   height of the candidate block under construction when the
                     builder first observed the transaction
    block_height     the emitted block the transaction was finally placed in

``block_height - arrival_height`` is how many blocks the transaction was deferred
through the pending queue, i.e. its inclusion latency measured in blocks. 0 means
it was packed into the very block that was open when it arrived.

The analysis has two parts, exposed as subcommands so the expensive pass over the
(multi-GB) txlog is done once and the plot can be re-styled cheaply:

  histogram  Stream the txlog once and emit two intermediate histogram CSVs:
               <name>-deferral-hist.csv      height_diff,txn_count
               <name>-deferral-gas-hist.csv  height_diff,gas_lo,gas_hi,txn_count
             The second is a 2-D histogram over (height difference, sched_gas
             bin); the gas bin edges are set by --gas-edges and recorded in the
             file as [gas_lo, gas_hi) (gas_hi = -1 for the unbounded top bin;
             every bin is listed per height difference, empty ones with count
             0). Also prints count-weighted summary stats.

  plot       Render the 1-D histogram CSV as a bar chart of transaction count vs
             height difference. The y axis is log-scaled by default (the
             distribution is extremely skewed); pass --linear-y for linear.

  heatmap    Render the 2-D histogram CSV as a heatmap: height difference on x,
             gas bin on y, transaction count (or, with --normalize, the fraction
             of each gas bin's transactions) as color.

Examples:

    txlog_deferral_analysis.py histogram data-new/cw-lazyopen75-16-maxage-batch-1000-txlog.csv
    txlog_deferral_analysis.py plot data-new/cw-lazyopen75-16-maxage-batch-1000-deferral-hist.csv
    txlog_deferral_analysis.py heatmap data-new/cw-lazyopen75-16-maxage-batch-1000-deferral-gas-hist.csv --xmax 20

Styling matches scripts/analysis/repack_ibp_analysis.py.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LogNorm

# Figure style aligned with scripts/analysis/repack_ibp_analysis.py (and
# reexec_repack_analysis.py): compact, frameless legend, thin ticks. Saved at SAVE_DPI.
SAVE_DPI = 300
plt.rcParams["font.size"] = "8"
plt.rcParams["lines.markersize"] = 4
plt.rcParams["lines.linewidth"] = 1.2
plt.rcParams["xtick.major.size"] = 2
plt.rcParams["ytick.major.size"] = 2
plt.rcParams["xtick.major.width"] = 0.6
plt.rcParams["ytick.major.width"] = 0.6
plt.rcParams["xtick.major.pad"] = 1
plt.rcParams["ytick.major.pad"] = 1
plt.rcParams["legend.frameon"] = False
plt.rcParams["axes.spines.top"] = False
plt.rcParams["axes.spines.right"] = False

BAR_COLOR = "#1f77b4"
# Heatmap colormap: a reversed perceptually-uniform map so the densest cells are
# darkest while the sparsest are still a clearly visible yellow (light-to-white
# maps such as YlGnBu / Blues lose the sparse end against the page). Any
# matplotlib colormap name is accepted via --cmap.
DEFAULT_CMAP = "viridis_r"

# Columns read from the txlog; everything else is skipped at parse time.
TXLOG_COLUMNS = ["arrival_height", "block_height", "sched_gas"]
# Rows per streamed chunk. 5M rows x 3 int64 columns is ~120 MB resident.
DEFAULT_CHUNK_ROWS = 5_000_000

HIST_COLUMNS = ["height_diff", "txn_count"]
HIST2D_COLUMNS = ["height_diff", "gas_lo", "gas_hi", "txn_count"]
# Default sched_gas bin edges (upper edge open, last bin unbounded). Doubling
# from 25k: the C-chain's 21k plain transfers land in the first bin, ~45k ERC-20
# transfers in the second, and the heavy tail (p99 ~ 1M, max ~ 20M) spreads
# over the rest.
DEFAULT_GAS_EDGES = [25_000, 50_000, 100_000, 200_000, 400_000, 800_000, 1_600_000, 3_200_000]


# --- part 1: data processing ------------------------------------------------


def default_hist_path(txlog: Path, kind: str = "hist") -> Path:
    """<txlog dir>/<stem minus a trailing '-txlog'>-deferral-<kind>.csv"""
    stem = txlog.stem
    if stem.endswith("-txlog"):
        stem = stem[: -len("-txlog")]
    elif stem == "txlog":
        stem = txlog.parent.name or "txlog"
    return txlog.parent / f"{stem}-deferral-{kind}.csv"


def gas_bin_bounds(edges: list[int]) -> list[tuple[int, int]]:
    """[gas_lo, gas_hi) per bin for sorted interior ``edges``: [0, e0), [e0, e1),
    ..., [e_last, inf). inf is stored as -1 in the CSV (see HIST2D_COLUMNS)."""
    lows = [0] + list(edges)
    highs = list(edges) + [-1]
    return list(zip(lows, highs))


def build_histograms(
    txlog: Path, chunk_rows: int, gas_edges: list[int]
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Stream the txlog once and count transactions per
    (block_height - arrival_height) and per (that, sched_gas bin). Returns the
    1-D histogram (HIST_COLUMNS, sorted by height_diff) and the 2-D histogram
    (HIST2D_COLUMNS, sorted by height_diff then gas_lo; every bin per diff)."""
    if any(e <= 0 for e in gas_edges):
        raise ValueError("--gas-edges must all be > 0 (the first bin already starts at 0)")
    edges = np.asarray(sorted(set(gas_edges)), dtype="int64")
    nbins = len(edges) + 1
    counts: dict[int, int] = {}
    counts2d: dict[tuple[int, int], int] = {}
    rows = 0
    reader = pd.read_csv(
        txlog,
        usecols=TXLOG_COLUMNS,
        dtype={c: "int64" for c in TXLOG_COLUMNS},
        chunksize=chunk_rows,
    )
    for i, chunk in enumerate(reader):
        diff = chunk["block_height"].to_numpy() - chunk["arrival_height"].to_numpy()
        vals, n = np.unique(diff, return_counts=True)
        for v, c in zip(vals.tolist(), n.tolist()):
            counts[v] = counts.get(v, 0) + c
        # Gas bin index: number of edges <= gas, i.e. bin k covers [e_{k-1}, e_k).
        gbin = np.searchsorted(edges, chunk["sched_gas"].to_numpy(), side="right")
        key = diff * nbins + gbin
        kvals, kn = np.unique(key, return_counts=True)
        for k, c in zip(kvals.tolist(), kn.tolist()):
            cell = (k // nbins, k % nbins)
            counts2d[cell] = counts2d.get(cell, 0) + c
        rows += len(chunk)
        print(
            f"  chunk {i + 1}: {rows:,} rows, {len(counts)} distinct diffs, "
            f"{len(counts2d)} non-empty (diff, gas) cells",
            file=sys.stderr,
        )
    hist = pd.DataFrame(sorted(counts.items()), columns=HIST_COLUMNS)
    # Emit every (diff, bin) cell for each observed diff, including empty ones,
    # so the CSV records the full gas-bin chain and the heatmap never has to
    # infer a bin that happened to be empty.
    bounds = gas_bin_bounds(edges.tolist())
    hist2d = pd.DataFrame(
        [
            (d, bounds[b][0], bounds[b][1], counts2d.get((d, b), 0))
            for d in sorted(counts)
            for b in range(nbins)
        ],
        columns=HIST2D_COLUMNS,
    )
    return hist, hist2d


def weighted_quantile(values: np.ndarray, counts: np.ndarray, q: float) -> float:
    """q-quantile of a histogram (values sorted ascending, counts per value)."""
    cum = np.cumsum(counts)
    idx = int(np.searchsorted(cum, q * cum[-1], side="left"))
    return float(values[min(idx, len(values) - 1)])


def print_stats(hist: pd.DataFrame) -> None:
    v = hist["height_diff"].to_numpy(dtype="float64")
    c = hist["txn_count"].to_numpy(dtype="float64")
    total = c.sum()
    if total <= 0:
        print("empty histogram")
        return
    mean = float((v * c).sum() / total)
    print(f"transactions: {int(total):,}")
    print(f"height_diff  min={int(v.min())} max={int(v.max())} mean={mean:.3f}")
    for q in (0.50, 0.90, 0.99, 0.999):
        print(f"  p{q * 100:g}: {weighted_quantile(v, c, q):.0f}")
    zero = float(c[v == 0].sum()) if (v == 0).any() else 0.0
    print(f"  packed into arrival block (diff=0): {zero / total * 100:.2f}%")
    neg = float(c[v < 0].sum()) if (v < 0).any() else 0.0
    if neg:
        print(f"  WARNING: {int(neg):,} rows with negative diff (block before arrival)")


def cmd_histogram(args: argparse.Namespace) -> int:
    txlog = Path(args.txlog)
    if not txlog.is_file():
        raise FileNotFoundError(f"txlog not found: {txlog}")
    out = Path(args.output) if args.output else default_hist_path(txlog, "hist")
    out2d = Path(args.output_gas) if args.output_gas else default_hist_path(txlog, "gas-hist")
    print(f"Streaming {txlog} ({txlog.stat().st_size / 1e9:.2f} GB) ...", file=sys.stderr)
    hist, hist2d = build_histograms(txlog, args.chunk_rows, args.gas_edges)
    out.parent.mkdir(parents=True, exist_ok=True)
    hist.to_csv(out, index=False)
    out2d.parent.mkdir(parents=True, exist_ok=True)
    hist2d.to_csv(out2d, index=False)
    print(f"Wrote {len(hist)} histogram rows to {out}")
    print(f"Wrote {len(hist2d)} (height_diff, gas bin) rows to {out2d}")
    print_stats(hist)
    return 0


# --- part 2: plotting -------------------------------------------------------


def load_histogram(path: Path) -> pd.DataFrame:
    hist = pd.read_csv(path)
    missing = [c for c in HIST_COLUMNS if c not in hist.columns]
    if missing:
        raise ValueError(f"{path} is missing columns: {', '.join(missing)}")
    return hist.sort_values("height_diff").reset_index(drop=True)


def fig_deferral_histogram(
    hist: pd.DataFrame, out_path: Path, xmax: int | None, logy: bool, fmt: str
) -> None:
    """Bar chart: transaction count per height difference. Bars beyond ``xmax``
    are folded into a final '>= xmax' bar so the tail is not silently dropped."""
    v = hist["height_diff"].to_numpy()
    c = hist["txn_count"].to_numpy(dtype="float64")
    total = c.sum()

    labels = None
    if xmax is not None and (v > xmax).any():
        tail = c[v > xmax].sum()
        keep = v <= xmax
        v, c = v[keep], c[keep]
        v = np.append(v, xmax + 1)
        c = np.append(c, tail)
        labels = [str(x) for x in v[:-1]] + [f"$\\geq${xmax + 1}"]

    fig, ax = plt.subplots(figsize=(3.5, 2))
    ax.bar(v, c / 1e6, width=0.8, color=BAR_COLOR)
    ax.set_xlabel("Blocks deferred (block height $-$ arrival height)", labelpad=1)
    ax.set_ylabel("Transactions (M)", labelpad=1)
    if labels is not None:
        # Only label the folded tail bar specially; keep integer ticks elsewhere.
        ticks = list(ax.get_xticks())
        # Drop regular ticks at/after the fold so they cannot collide with the
        # tail bar's label.
        ticks = [t for t in ticks if v.min() <= t < xmax]
        ax.set_xticks(ticks + [xmax + 1])
        ax.set_xticklabels([f"{int(t)}" for t in ticks] + [labels[-1]])
    if logy:
        ax.set_yscale("log")
    else:
        ax.set_ylim(bottom=0)
    ax.set_xlim(left=v.min() - 0.6, right=v.max() + 0.6)
    # Stats are computed on the unfolded histogram so the tail fold does not
    # affect them.
    hv = hist["height_diff"].to_numpy(dtype="float64")
    hc = hist["txn_count"].to_numpy(dtype="float64")
    mean = (hv * hc).sum() / total
    p90 = weighted_quantile(hv, hc, 0.90)
    p99 = weighted_quantile(hv, hc, 0.99)
    ax.text(
        0.98, 0.95,
        f"n = {int(total):,}\nmean = {mean:.2f}\np90 = {p90:.0f}\np99 = {p99:.0f}",
        transform=ax.transAxes, ha="right", va="top", fontsize=7,
    )
    fig.tight_layout()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, dpi=SAVE_DPI)
    plt.close(fig)


def _with_format(out: Path, fmt: str) -> Path:
    """Append the image extension unless it is already there. Leaves dotted
    stems (run.v2) alone, unlike Path.with_suffix."""
    return out if out.suffix == f".{fmt}" else Path(f"{out}.{fmt}")


def cmd_plot(args: argparse.Namespace) -> int:
    hist_path = Path(args.histogram)
    if not hist_path.is_file():
        raise FileNotFoundError(f"histogram CSV not found: {hist_path}")
    hist = load_histogram(hist_path)
    if args.format == "pgf":
        matplotlib.use("pgf")
        matplotlib.rcParams.update({
            "pgf.texsystem": "pdflatex",
            "font.family": "serif",
            "text.usetex": True,
            "pgf.rcfonts": False,
        })
    out = Path(args.output) if args.output else hist_path.with_name(
        hist_path.stem.removesuffix("-hist") + "-histogram"
    )
    out = _with_format(out, args.format)
    fig_deferral_histogram(hist, out, args.xmax, args.logy, args.format)
    print(f"Wrote {out}")
    print_stats(hist)
    return 0


def load_histogram2d(path: Path) -> pd.DataFrame:
    hist = pd.read_csv(path)
    missing = [c for c in HIST2D_COLUMNS if c not in hist.columns]
    if missing:
        raise ValueError(f"{path} is missing columns: {', '.join(missing)}")
    return hist


def _gas_tick(x: int) -> str:
    """Compact gas value for a bin-boundary tick: 25k, 1.6M, ..."""
    if x >= 1_000_000:
        return f"{x / 1e6:g}M"
    if x >= 1_000:
        return f"{x / 1e3:g}k"
    return str(x)


def fig_deferral_gas_heatmap(
    hist2d: pd.DataFrame, out_path: Path, xmax: int | None, normalize: bool, fmt: str,
    cmap: str = DEFAULT_CMAP,
) -> None:
    """Heatmap of transaction count over (height difference, sched_gas bin).
    Differences beyond ``xmax`` are folded into a final '>= xmax+1' column. With
    ``normalize`` each gas row is divided by its total so the color shows, per gas
    bin, the fraction of its transactions deferred by each amount."""
    df = hist2d.copy()
    if xmax is not None and (df["height_diff"] > xmax).any():
        df["height_diff"] = df["height_diff"].clip(upper=xmax + 1)
        df = df.groupby(["height_diff", "gas_lo", "gas_hi"], as_index=False)["txn_count"].sum()
    # Rebuild the full gas-bin chain from every edge mentioned (lower or upper),
    # so a bin that is empty everywhere still gets its row; the unbounded top
    # bin (gas_hi = -1) is last. x is the contiguous integer range so an absent
    # height difference shows as a blank column rather than collapsing the axis.
    edges = sorted(set(df["gas_lo"].tolist()) | set(df.loc[df["gas_hi"] >= 0, "gas_hi"].tolist()))
    edges = [e for e in edges if e > 0]
    bins = np.asarray(gas_bin_bounds(edges))
    xs = np.arange(int(df["height_diff"].min()), int(df["height_diff"].max()) + 1)
    grid = (
        df.pivot_table(index="gas_lo", columns="height_diff", values="txn_count",
                       aggfunc="sum", fill_value=0)
        .reindex(index=bins[:, 0], columns=xs, fill_value=0)
        .to_numpy(dtype="float64")
    )
    if normalize:
        row_tot = grid.sum(axis=1, keepdims=True)
        grid = np.divide(grid, row_tot, out=np.zeros_like(grid), where=row_tot > 0)
    # Empty cells: masked so they render as the figure background, not the
    # bottom of the log color scale.
    masked = np.ma.masked_where(grid <= 0, grid)
    vmin = float(masked.min()) if masked.count() else 1.0
    vmax = float(masked.max()) if masked.count() else 1.0
    if normalize:
        # A lone transaction in a huge bin gives a ~1e-8 fraction; floor the
        # scale so those cells do not flatten the range that matters.
        vmin = max(vmin, 1e-6)
    if vmin >= vmax:
        vmin = vmax / 10 if vmax > 0 else 1e-3

    fig, ax = plt.subplots(figsize=(1.875, 1.0))
    x_edges = np.arange(len(xs) + 1) - 0.5
    y_edges = np.arange(len(bins) + 1) - 0.5
    # Empty (masked) cells stay white; see DEFAULT_CMAP for the colormap choice.
    # Kept as vector (not rasterized): the grid is only a few hundred cells, and
    # a rasterized mesh makes the pgf backend emit a PNG sidecar referenced by a
    # bare relative name, which fails to resolve when the .pgf is \input from
    # another directory (the sidecar is also easy to forget to copy).
    # edgecolors="face" with a hairline width closes the white seams PDF viewers
    # otherwise draw between adjacent vector cells.
    mesh = ax.pcolormesh(
        x_edges, y_edges, masked, cmap=cmap, norm=LogNorm(vmin=vmin, vmax=vmax),
        edgecolors="face", linewidth=0.2,
    )
    # x ticks: integer diffs; label the folded column specially.
    # positions = np.arange(len(xs))
    # if xmax is not None and len(xs) and xs[-1] == xmax + 1:
    #     step = max(1, len(xs) // 8)
    #     keep = [i for i in positions[:-1] if xs[i] % step == 0 and xs[i] < xmax]
    #     ax.set_xticks(list(keep) + [positions[-1]])
    #     ax.set_xticklabels([str(xs[i]) for i in keep] + [f"$\\geq${xmax + 1}"])
    # else:
    #     step = max(1, len(xs) // 8)
    #     keep = [i for i in positions if xs[i] % step == 0]
    #     ax.set_xticks(keep)
    #     ax.set_xticklabels([str(xs[i]) for i in keep])
    # y ticks sit on the bin BOUNDARIES (like a log-scale axis), not on the rows:
    # the bottom edge (0) and the top of the unbounded bin (inf) are left
    # unlabeled, every interior edge is labeled with its gas value.
    # Only every other boundary is labeled to keep the axis uncluttered,
    # starting from the second one (50k with the default edges).
    interior = [int(lo) for lo, _ in bins[1:]]
    ax.set_yticks(y_edges[1:-1][1::2])
    ax.set_yticklabels([_gas_tick(e) for e in interior[1::2]])
    ax.set_xlabel("Blocks Deferred", labelpad=0)
    ax.set_ylabel("Gas", labelpad=1)
    # Short y tick marks make the boundary placement of the gas labels explicit;
    # x ticks (centered on columns) need none.
    ax.tick_params(axis="x", length=0)
    ax.tick_params(axis="y", length=0)
    for side in ("top", "right", "left", "bottom"):
        ax.spines[side].set_visible(False)
    cbar = fig.colorbar(mesh, ax=ax, pad=0.01)
    cbar.set_label("Fraction of gas bin" if normalize else "Transactions", labelpad=2)
    cbar.outline.set_visible(False)
    cbar.ax.tick_params(which="both", length=0)
    # Matplotlib rasterizes a continuous colorbar's gradient by default; force it
    # to vector for the same pgf reason as the mesh above.
    cbar.solids.set_rasterized(False)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    plt.subplots_adjust(left=0.22, right=0.98, top=0.99, bottom=0.22)
    fig.savefig(out_path, dpi=SAVE_DPI)
    plt.close(fig)


def cmd_heatmap(args: argparse.Namespace) -> int:
    hist_path = Path(args.histogram)
    if not hist_path.is_file():
        raise FileNotFoundError(f"2-D histogram CSV not found: {hist_path}")
    hist2d = load_histogram2d(hist_path)
    if args.format == "pgf":
        matplotlib.use("pgf")
        matplotlib.rcParams.update({
            "pgf.texsystem": "pdflatex",
            "font.family": "serif",
            "text.usetex": True,
            "pgf.rcfonts": False,
        })
    suffix = "-heatmap-norm" if args.normalize else "-heatmap"
    out = Path(args.output) if args.output else hist_path.with_name(
        hist_path.stem.removesuffix("-hist") + suffix
    )
    out = _with_format(out, args.format)
    fig_deferral_gas_heatmap(hist2d, out, args.xmax, args.normalize, args.format, args.cmap)
    print(f"Wrote {out}")
    return 0


# --- CLI --------------------------------------------------------------------


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)

    h = sub.add_parser("histogram", help="stream a txlog and emit the height-diff histogram CSV")
    h.add_argument("txlog", help="txlog CSV (one row per packed transaction)")
    h.add_argument(
        "-o", "--output", default=None,
        help="histogram CSV to write (default: <txlog dir>/<name>-deferral-hist.csv)",
    )
    h.add_argument(
        "--output-gas", default=None,
        help="2-D (height diff x gas bin) histogram CSV to write "
        "(default: <txlog dir>/<name>-deferral-gas-hist.csv)",
    )
    h.add_argument(
        "--gas-edges", type=int, nargs="+", default=DEFAULT_GAS_EDGES, metavar="GAS",
        help="interior sched_gas bin edges for the 2-D histogram; bins are "
        "[0,e0), [e0,e1), ..., [eN,inf) (default: %(default)s)",
    )
    h.add_argument(
        "--chunk-rows", type=int, default=DEFAULT_CHUNK_ROWS,
        help="rows per streamed chunk (default: %(default)s)",
    )
    h.set_defaults(func=cmd_histogram)

    p = sub.add_parser("plot", help="render a histogram CSV as a bar chart")
    p.add_argument("histogram", help="histogram CSV produced by the `histogram` subcommand")
    p.add_argument(
        "-o", "--output", default=None,
        help="output image path without extension (default: next to the histogram CSV)",
    )
    p.add_argument(
        "--format", choices=["pdf", "png", "pgf"], default="pdf",
        help="output image format (default: %(default)s)",
    )
    p.add_argument(
        "--xmax", type=int, default=None,
        help="fold height differences above this into a single '>=' tail bar",
    )
    # The distribution is extremely skewed (~80% of transactions at diff 0, a
    # tail past 100 blocks holding single-digit counts), so on a linear axis
    # everything beyond the first two bars is invisible. Log is the default.
    p.add_argument(
        "--linear-y", dest="logy", action="store_false",
        help="use a linear y axis instead of the default log scale",
    )
    p.add_argument(
        "--logy", dest="logy", action="store_true",
        help="log-scale the y axis (the default; accepted for compatibility)",
    )
    p.set_defaults(logy=True)
    p.set_defaults(func=cmd_plot)

    m = sub.add_parser("heatmap", help="render the 2-D (height diff x gas bin) histogram CSV as a heatmap")
    m.add_argument("histogram", help="2-D histogram CSV produced by the `histogram` subcommand (-deferral-gas-hist.csv)")
    m.add_argument(
        "-o", "--output", default=None,
        help="output image path without extension (default: next to the histogram CSV)",
    )
    m.add_argument(
        "--format", choices=["pdf", "png", "pgf"], default="pdf",
        help="output image format (default: %(default)s)",
    )
    m.add_argument(
        "--xmax", type=int, default=None,
        help="fold height differences above this into a single '>=' tail column",
    )
    m.add_argument(
        "--normalize", action="store_true",
        help="color = fraction of each gas bin's transactions (row-normalized) instead of raw count",
    )
    m.add_argument(
        "--cmap", default=DEFAULT_CMAP,
        help="matplotlib colormap name (default: %(default)s; try magma_r, plasma_r, cividis_r, Blues)",
    )
    m.set_defaults(func=cmd_heatmap)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
