#!/usr/bin/env python3
"""Plot latency against gas cost from op-latency-log.csv, one point per row.

Every row of the CSV is plotted, but for those that cannot be placed (see
below): one per (opcode, gas) pair of instructions, and those the report adds
for calls that failed, precompile calls, code deposits, the time
transactions spent outside the interpreter loop and the time parallel executor
tasks spent outside the transactions they applied. Each becomes a point at
(gas, mean_ns):
  - color encodes |log2_deviation|, i.e. how far the row sits from the
    linear gas->latency model,
  - marker area encodes `count`: rows are bucketed into whole-decade count
    ranges, and each bucket's area ~ (its upper bound)**--size-exponent,
  - points sharing the same name are connected by a thin line (sorted by gas).

Instruction rows are named by their opcode, and the other rows by what they
are (see row_name):
  - PRECOMPILE_<address>: the precompile's name, such as "ecrecover",
  - CODE_DEPOSIT: "code deposit",
  - TX_NO_CODE and TX_CODE: "tx without code" and "tx with code", whose gas is
    the intrinsic gas, less any for verifying predicates,
  - EXECUTE_TASK and VALIDATE_TASK: "execute task" and "validate task", the
    time the prebuilt-schedule executor's tasks spent outside the
    transactions they applied, whose gas is a nominal 1 gas per task,
  - rows of calls that failed: what was called and why it failed, such as
    "CALL (out of gas)" for CALL_OOG, "ecrecover (out of gas)" for
    PRECOMPILE_OOG_<address> and "CREATE2 (address collision)" for
    CREATE2_COLLISION.

Failed calls and tasks are drawn but do not set the color scale; see --vmax.
Both sit far off the model: failed calls burn gas without doing the work it
pays for, and tasks are priced at a nominal 1 gas.

The reference line is the linear model with log2_deviation == 0:
    mean_ns = k * gas,  k = mean_ns_per_gas / 2**log2_deviation
which is the median ns-per-gas ratio. Both axes are log-scaled (gas and latency
span several orders of magnitude; the linear model is still a straight line).
Rows that cannot be placed on the log axes are skipped: those with gas == 0,
which also have no defined deviation, and those with mean_ns <= 0, which can
happen once the clock-read overhead is subtracted.

The figure is ACM single-column width (FIG_SIZE inches).

Usage (from the repo root):
  python3 scripts/analysis/op_latency_plot.py \
      --csv output/op-latency-log.csv --out output/op-latency --format pgf
"""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib
import matplotlib.transforms
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap, Normalize
from matplotlib.ticker import FixedLocator, FuncFormatter, LogLocator, NullFormatter

# Figure style aligned with scripts/analysis/repack_ibp_analysis.py (and
# repack_overhead_analysis.py): compact, frameless legend, thin ticks. Saved at SAVE_DPI.
SAVE_DPI = 300
FIG_SIZE = (3.5, 2.2)  # matches the paper's single-column figures (3.5 in wide, resized to \linewidth)
plt.rcParams["font.size"] = "8"
plt.rcParams["lines.markersize"] = 4
plt.rcParams["lines.linewidth"] = 1.2
plt.rcParams["xtick.major.size"] = 2
plt.rcParams["ytick.major.size"] = 2
plt.rcParams["xtick.major.width"] = 0.6
plt.rcParams["ytick.major.width"] = 0.6
plt.rcParams["xtick.minor.width"] = 0.4
plt.rcParams["ytick.minor.width"] = 0.4
plt.rcParams["xtick.major.pad"] = 2
plt.rcParams["ytick.major.pad"] = 2
plt.rcParams["legend.frameon"] = False
plt.rcParams["legend.handlelength"] = 1.4
plt.rcParams["legend.handletextpad"] = 0.5
plt.rcParams["legend.labelspacing"] = 0.2
plt.rcParams["legend.columnspacing"] = 1.5
plt.rcParams["axes.spines.top"] = False
plt.rcParams["axes.spines.right"] = False

REQUIRED_COLUMNS = ["op", "gas", "count", "mean_ns", "mean_ns_per_gas", "log2_deviation"]

# Single-hue sequential ramp (light -> dark): near the model reads pale,
# far from the model reads dark.
DEVIATION_CMAP = LinearSegmentedColormap.from_list(
    "deviation", ["#fcbba1", "#fb6a4a", "#cb181d", "#67000d"]
)
MODEL_LINE_COLOR = "#000000"
OP_LINE_COLOR = "#9e9e9e"
LABEL_FONTSIZE = 8  # same as the axis labels (font.size)
LEGEND_FONTSIZE = 8

# The precompiles that the C-Chain can run, by address.
PRECOMPILE_NAMES = {
    0x01: "ecrecover",
    0x02: "sha256",
    0x03: "ripemd160",
    0x04: "identity",
    0x05: "modexp",
    0x06: "ecAdd",
    0x07: "ecMul",
    0x08: "ecPairing",
    0x09: "blake2f",
    0x0A: "pointEvaluation",
    0x0100: "p256Verify",
    0x0100000000000000000000000000000000000000: "genesisContract",
    0x0100000000000000000000000000000000000001: "nativeAssetBalance",
    0x0100000000000000000000000000000000000002: "nativeAssetCall",
    0x0200000000000000000000000000000000000005: "warp",
}
# Names of the rows that are neither instructions nor precompile calls.
OTHER_ROW_NAMES = {
    "CODE_DEPOSIT": "code deposit",
    "TX_NO_CODE": "tx without code",
    "TX_CODE": "tx with code",
    "EXECUTE_TASK": "execute task",
    "VALIDATE_TASK": "validate task",
}
# Why the call of a row with this op suffix failed: CALL-, CREATE- or
# precompile calls that could not pay their gas, and CREATE or CREATE2 whose
# address was already taken.
FAILURE_CAUSES = {
    "_OOG": "out of gas",
    "_COLLISION": "address collision",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--csv", type=Path, default=Path("output/op-latency-log.csv"),
                        help="Input CSV (default: %(default)s).")
    parser.add_argument("--out", type=Path, default=Path("output/op-latency"),
                        help="Output path without extension; --format sets the "
                             "extension (default: %(default)s).")
    parser.add_argument("--format", choices=["pdf", "png", "pgf"], default="pdf",
                        help="Output image format (default: %(default)s).")
    parser.add_argument("--size-exponent", type=float, default=0.25,
                        help="Bucket marker area ~ (bucket upper bound)**exponent "
                             "(1 = proportional; default: %(default)s).")
    parser.add_argument("--min-size", type=float, default=0.4,
                        help="Minimum marker area (pt^2) so low-count rows stay visible "
                             "(default: %(default)s).")
    parser.add_argument("--max-size", type=float, default=40.0,
                        help="Marker area (pt^2) for the largest count bucket "
                             "(default: %(default)s).")
    parser.add_argument("--size-bins", type=int, default=4,
                        help="Number of whole-decade count buckets for marker size "
                             "(default: %(default)s).")
    parser.add_argument("--vmax", type=float, default=None,
                        help="Clip |log2_deviation| color scale at this value "
                             "(default: max observed over the rows other than "
                             "failed calls and tasks, which are clipped to the "
                             "darkest color).")
    parser.add_argument("--label-min-count", type=float, default=1e6,
                        help="Only rows with count >= this are eligible for outlier labels "
                             "(default: %(default)g).")
    parser.add_argument("--label-min-deviation", type=float, default=3.0,
                        help="Only rows with |log2_deviation| >= this (i.e. at least "
                             "2**this times off the model) are eligible for outlier "
                             "labels (default: %(default)s).")
    parser.add_argument("--label-top", type=int, default=12,
                        help="Annotate the N ops with the largest |log2_deviation| among rows "
                             "with count >= --label-min-count (0 to disable; "
                             "default: %(default)s).")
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


def usetex() -> bool:
    return bool(matplotlib.rcParams["text.usetex"])


def en_dash() -> str:
    # pdflatex chokes on a raw Unicode en dash; "--" is its ligature for one.
    return "--" if usetex() else "–"


def precompile_name(address: str) -> str:
    value = int(address, 16)
    return PRECOMPILE_NAMES.get(value, f"precompile {value:#x}")


def row_name(op: str) -> str:
    """The name a row is plotted and labelled under; see the module docstring."""
    if op in OTHER_ROW_NAMES:
        return OTHER_ROW_NAMES[op]
    if op.startswith("PRECOMPILE_OOG_"):
        return f"{precompile_name(op.removeprefix('PRECOMPILE_OOG_'))} ({FAILURE_CAUSES['_OOG']})"
    if op.startswith("PRECOMPILE_"):
        return precompile_name(op.removeprefix("PRECOMPILE_"))
    for suffix, cause in FAILURE_CAUSES.items():
        if op.endswith(suffix):
            return f"{op.removesuffix(suffix)} ({cause})"
    return op


# Rows whose gas is a nominal price rather than gas charged for their work.
NOMINAL_GAS_ROWS = {"EXECUTE_TASK", "VALIDATE_TASK"}


def row_failed(op: str) -> bool:
    """Whether a row is of calls that failed, which burn gas without doing the
    work it pays for and so sit far below the model."""
    return op.startswith("PRECOMPILE_OOG_") or op.endswith(tuple(FAILURE_CAUSES))


def load(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path)
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise SystemExit(f"{path}: missing columns {missing}")
    df["name"] = df["op"].map(row_name)
    df["failed"] = df["op"].map(row_failed)
    df["nominal"] = df["op"].isin(NOMINAL_GAS_ROWS)
    df = df.dropna(subset=["log2_deviation", "mean_ns_per_gas"])
    df = df[(df["gas"] > 0) & (df["mean_ns"] > 0) & (df["count"] > 0)].copy()
    df["abs_dev"] = df["log2_deviation"].abs()
    return df


def model_ratio(df: pd.DataFrame) -> float:
    """ns-per-gas of the log2_deviation == 0 line, recovered from every row."""
    return float(np.median(df["mean_ns_per_gas"] / np.exp2(df["log2_deviation"])))


def count_bins(count: pd.Series, n_bins: int) -> np.ndarray:
    """Bin edges for `count`: n_bins buckets, each spanning a whole number of
    decades from the decade of the smallest count; the last edge is the exact
    maximum count."""
    lo_exp = int(np.floor(np.log10(count.min())))
    step = max(1, int(np.ceil((np.log10(count.max()) - lo_exp) / n_bins)))
    edges = [10.0 ** (lo_exp + i * step) for i in range(n_bins)]
    edges = [e for e in edges if e < count.max()]
    return np.array(edges + [float(count.max())])


def bin_areas(edges: np.ndarray, args: argparse.Namespace) -> np.ndarray:
    """Area of each bucket ~ (bucket upper bound)**size_exponent, scaled so the
    top bucket gets --max-size; --min-size is a floor so low buckets stay visible."""
    frac = (edges[1:] / edges[-1]) ** args.size_exponent
    return args.min_size + frac * (args.max_size - args.min_size)


def marker_sizes(count: pd.Series, edges: np.ndarray, args: argparse.Namespace) -> np.ndarray:
    # Buckets are [e_i, e_{i+1}); the last one also includes the maximum.
    n_bins = len(edges) - 1
    idx = np.clip(np.searchsorted(edges, count.to_numpy(dtype=float), side="right") - 1,
                  0, n_bins - 1)
    return bin_areas(edges, args)[idx]


def pow10_label(value: float) -> str:
    exp = np.log10(value)
    if np.isclose(exp, round(exp)):
        exp = int(round(exp))
        return "$1$" if exp == 0 else f"$10^{{{exp}}}$"
    mant, exp = f"{value:.2e}".split("e")
    return f"${float(mant):g}\\times10^{{{int(exp)}}}$"


def size_legend_handles(edges: np.ndarray, args: argparse.Namespace):
    """One legend circle per count bucket, labelled with its range."""
    return [plt.scatter([], [], s=area, facecolor="#9e9e9e", edgecolor="none",
                        label=f"Count {pow10_label(a)}{en_dash()}{pow10_label(b)}")
            for a, b, area in zip(edges[:-1], edges[1:], bin_areas(edges, args))]


def format_ns(value: float, _pos=None) -> str:
    """Tick label for a latency in ns, scaled to ns / µs / ms."""
    for scale, unit in ((1e6, "ms"), (1e3, r"$\mu$s"), (1.0, "ns")):
        if value >= scale:
            return f"{value / scale:g} {unit}"
    return f"{value:g} ns"


# Outlier labelling. Labelled points closer than CLUSTER_PT to each other form a
# group whose labels are stacked in one column beside the group, ordered like the
# points (top to bottom) so the leader lines run side by side. A lone point uses
# radial candidates around it. Every candidate is scored and the best wins:
# score = covered data points * LABEL_COVER_WEIGHT + mean leader length (pt).
CLUSTER_PT = 20
SINGLE_RADII_PT = (10, 16, 24, 34, 46, 60, 80, 100)
SINGLE_ANGLES_DEG = tuple(range(0, 360, 15))
GROUP_DX_PT = (12, 16, 24, 34, 46, 60, 80)
GROUP_DY_PT = tuple(range(-120, 121, 10))
LABEL_LINE_PT = LABEL_FONTSIZE * 1.35  # row pitch inside a stacked group
LABEL_COVER_WEIGHT = 3.0
# Hand-placed labels: name -> (dx, dy) offset in points from its point, label
# centred there. These names skip the automatic placement and clustering.
LABEL_FIXED_OFFSETS_PT = {
    "CALL": (0, 8),
}
# Hand-placed label columns for groups: set of names -> (dx, dy, row order).
# The column goes dx points right of the group's rightmost point (left of the
# leftmost if dx < 0), centred dy points above the group's mean height, with
# rows top to bottom in the given name order (chosen so leader lines don't
# cross).
# It bypasses the scoring and the overlap checks.
LABEL_GROUP_FIXED_PT = {
    frozenset({"LOG1", "LOG2", "LOG3", "LOG4"}): (14, -20, ("LOG2", "LOG3", "LOG4", "LOG1")),
}
RING_AREA = 14  # pt^2, the hollow circle marking a labelled point


def _segment_hits_box(p0, p1, box) -> bool:
    """Whether the segment p0-p1 passes through box (sampled; boxes are small)."""
    t = np.linspace(0.0, 1.0, 24)[:, None]
    pts = np.asarray(p0) * (1 - t) + np.asarray(p1) * t
    return bool(np.any((pts[:, 0] > box.x0) & (pts[:, 0] < box.x1)
                       & (pts[:, 1] > box.y0) & (pts[:, 1] < box.y1)))


def _segments_cross(a0, a1, b0, b1) -> bool:
    """Whether segments a0-a1 and b0-b1 properly intersect."""
    def orient(p, q, r):
        return np.sign((q[0] - p[0]) * (r[1] - p[1]) - (q[1] - p[1]) * (r[0] - p[0]))
    return (orient(a0, a1, b0) != orient(a0, a1, b1)
            and orient(b0, b1, a0) != orient(b0, b1, a1))


def _clusters(points: np.ndarray, max_dist: float) -> list[list[int]]:
    """Single-linkage groups of point indices closer than max_dist."""
    parent = list(range(len(points)))

    def find(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    for i in range(len(points)):
        for j in range(i + 1, len(points)):
            if np.hypot(*(points[i] - points[j])) < max_dist:
                parent[find(i)] = find(j)
    groups: dict[int, list[int]] = {}
    for i in range(len(points)):
        groups.setdefault(find(i), []).append(i)
    return list(groups.values())


def _fixed_group_column(anchors: np.ndarray, pt: float, dx: float, dy: float):
    """The (ha, positions) of a hand-placed group column (see LABEL_GROUP_FIXED_PT)."""
    k = len(anchors)
    ha = "left" if dx >= 0 else "right"
    x = (anchors[:, 0].max() if dx >= 0 else anchors[:, 0].min()) + dx * pt
    top = anchors[:, 1].mean() + dy * pt + (k - 1) / 2 * LABEL_LINE_PT * pt
    return ha, [np.array([x, top - i * LABEL_LINE_PT * pt]) for i in range(k)]


def _group_candidates(anchors: np.ndarray, pt: float):
    """Yield (ha, [label position per anchor]) in display space. `anchors` is
    sorted top to bottom; label rows follow the same order."""
    k = len(anchors)
    if k == 1:
        for radius in SINGLE_RADII_PT:
            for angle in SINGLE_ANGLES_DEG:
                dx, dy = np.cos(np.radians(angle)), np.sin(np.radians(angle))
                ha = "left" if dx > 0.3 else "right" if dx < -0.3 else "center"
                yield ha, [anchors[0] + radius * pt * np.array([dx, dy])]
        return
    cy = anchors[:, 1].mean()
    for dx in GROUP_DX_PT:
        for dy in GROUP_DY_PT:
            for side, ha in ((1, "left"), (-1, "right")):
                x = (anchors[:, 0].max() if side > 0 else anchors[:, 0].min()) + side * dx * pt
                top = cy + dy * pt + (k - 1) / 2 * LABEL_LINE_PT * pt
                yield ha, [np.array([x, top - i * LABEL_LINE_PT * pt]) for i in range(k)]


def label_outliers(ax, df: pd.DataFrame, args: argparse.Namespace) -> None:
    """Label the names that stray furthest from the model (one label per name, at
    its worst row), considering only rows that occur at least --label-min-count
    times and sit at least 2**--label-min-deviation times off the model.

    Each labelled point gets a hollow ring and a leader line to its label. Nearby
    points are labelled as a group (see CLUSTER_PT). A placement must stay inside
    the axes, clear the legend, other rings and earlier labels, and its leader
    lines may not cross earlier ones; among those, the one covering the fewest
    data points with the shortest leaders wins. A group with no valid placement
    is reported and left unlabelled. Call after the layout is final (positions
    are in display space)."""
    frequent = df[(df["count"] >= args.label_min_count)
                  & (df["abs_dev"] >= args.label_min_deviation)]
    if frequent.empty:
        return
    worst = (frequent.loc[frequent.groupby("name")["abs_dev"].idxmax()]
             .nlargest(args.label_top, "abs_dev")).reset_index(drop=True)

    fig = ax.figure
    renderer = fig.canvas.get_renderer()
    pt = fig.dpi / 72  # display pixels per point
    axes_box = ax.get_window_extent(renderer)
    data_xy = ax.transData.transform(df[["gas", "mean_ns"]].to_numpy(dtype=float))
    anchors = ax.transData.transform(worst[["gas", "mean_ns"]].to_numpy(dtype=float))
    ring_r = np.sqrt(RING_AREA) / 2 * pt
    rings = [matplotlib.transforms.Bbox.from_extents(x - ring_r, y - ring_r, x + ring_r, y + ring_r)
             for x, y in anchors]
    obstacles = []
    legend = ax.get_legend()
    if legend is not None:
        obstacles.append(legend.get_window_extent(renderer))
    leaders: list[tuple] = []  # placed (anchor, label end) segments, display space
    text_style = dict(fontsize=LABEL_FONTSIZE, color="#222222", zorder=6,
                      bbox=dict(boxstyle="round,pad=0.1", fc="white", ec="none", alpha=0.85))

    # Hand-placed labels first; they then act as obstacles for the rest.
    fixed = [i for i in range(len(worst)) if worst.at[i, "name"] in LABEL_FIXED_OFFSETS_PT]
    for i in fixed:
        xy = (worst.at[i, "gas"], worst.at[i, "mean_ns"])
        dx, dy = LABEL_FIXED_OFFSETS_PT[worst.at[i, "name"]]
        text = ax.annotate(worst.at[i, "name"], xy, xytext=(dx, dy), textcoords="offset points",
                           ha="center", va="center", **text_style)
        obstacles.append(text.get_window_extent(renderer))
        ax.scatter([xy[0]], [xy[1]], s=RING_AREA, facecolor="none",
                   edgecolor="#222222", linewidth=0.5, zorder=5)

    # Bigger groups first: they need the most room.
    auto = [i for i in range(len(worst)) if i not in fixed]
    groups = [[auto[j] for j in g] for g in _clusters(anchors[auto], CLUSTER_PT * pt)]
    groups = sorted(groups, key=len, reverse=True)
    for group in groups:
        group = sorted(group, key=lambda i: -anchors[i, 1])  # top to bottom
        g_anchors = anchors[group]
        blockers = obstacles + [rings[j] for j in range(len(rings)) if j not in group]
        best = None  # (score, ha, positions)
        names = frozenset(worst.at[i, "name"] for i in group)
        fixed_column = LABEL_GROUP_FIXED_PT.get(names)
        if fixed_column is not None:
            dx, dy, order = fixed_column
            group = sorted(group, key=lambda i: order.index(worst.at[i, "name"]))
            g_anchors = anchors[group]
            best = (0.0, *_fixed_group_column(g_anchors, pt, dx, dy))
        for ha, positions in ([] if fixed_column is not None
                              else _group_candidates(g_anchors, pt)):
            boxes, ok = [], True
            for i, pos in zip(group, positions):
                probe = ax.annotate(worst.at[i, "name"], tuple(anchors[i]), xycoords="figure pixels",
                                    xytext=tuple(pos), textcoords="figure pixels",
                                    ha=ha, va="center", **text_style)
                box = probe.get_window_extent(renderer)
                probe.remove()
                if not (axes_box.x0 <= box.x0 and box.x1 <= axes_box.x1
                        and axes_box.y0 <= box.y0 and box.y1 <= axes_box.y1):
                    ok = False
                    break
                boxes.append(box)
            if not ok:
                continue
            segs = list(zip(g_anchors, positions))
            if any(b.overlaps(q) for b in boxes for q in blockers):
                continue
            if any(_segment_hits_box(a, e, q) for a, e in segs for q in blockers
                   if not q.contains(*a)):
                continue
            if any(_segment_hits_box(a, e, b) for a, e in segs for b in boxes
                   if not b.contains(*e)):
                continue  # a leader would run through another label of the group
            if any(_segments_cross(a, e, c, d) for a, e in segs for c, d in leaders):
                continue
            if any(_segments_cross(*segs[i], *segs[j])
                   for i in range(len(segs)) for j in range(i + 1, len(segs))):
                continue
            covered = sum(int(np.count_nonzero(
                (data_xy[:, 0] > b.x0) & (data_xy[:, 0] < b.x1)
                & (data_xy[:, 1] > b.y0) & (data_xy[:, 1] < b.y1))) for b in boxes)
            length = np.mean([np.hypot(*(e - a)) for a, e in segs]) / pt
            score = covered * LABEL_COVER_WEIGHT + length
            if best is None or score < best[0]:
                best = (score, ha, positions)
        if best is None:
            print("label: no free position for "
                  + ", ".join(worst.at[i, "name"] for i in group) + "; skipped")
            continue
        _, ha, positions = best
        for i, pos in zip(group, positions):
            xy = (worst.at[i, "gas"], worst.at[i, "mean_ns"])
            text = ax.annotate(
                worst.at[i, "name"], xy,
                xytext=tuple((pos - anchors[i]) / pt), textcoords="offset points",
                ha=ha, va="center",
                # Attach every leader at the middle of the label's near edge.
                arrowprops=dict(arrowstyle="-", color="#222222", linewidth=0.4,
                                shrinkA=0, shrinkB=np.sqrt(RING_AREA) / 2,
                                relpos={"left": (0.0, 0.5), "right": (1.0, 0.5)}.get(ha, (0.5, 0.5))),
                **text_style)
            obstacles.append(text.get_window_extent(renderer))
            leaders.append((anchors[i], pos))
            ax.scatter([xy[0]], [xy[1]], s=RING_AREA, facecolor="none",
                       edgecolor="#222222", linewidth=0.5, zorder=5)


def main() -> None:
    args = parse_args()
    df = load(args.csv)
    if df.empty:
        raise SystemExit("no plottable rows")
    k = model_ratio(df)
    edges = count_bins(df["count"], args.size_bins)

    fig, ax = plt.subplots(figsize=FIG_SIZE, dpi=SAVE_DPI)
    ax.set_xscale("log")
    ax.set_yscale("log")

    # Per-name connecting lines, drawn underneath the points.
    for _, grp in df.groupby("name", sort=False):
        if len(grp) < 2:
            continue
        grp = grp.sort_values("gas")
        ax.plot(grp["gas"], grp["mean_ns"], color=OP_LINE_COLOR,
                linewidth=0.25, alpha=0.5, zorder=1)

    # Linear model: mean_ns = k * gas.
    gx = np.geomspace(df["gas"].min(), df["gas"].max(), 200)
    ax.plot(gx, k * gx, color=MODEL_LINE_COLOR, linewidth=0.8, zorder=2,
            label=f"Median Ratio = {k:.3g} ns/gas")

    # Points: draw far-from-model last so they are not buried.
    df = df.sort_values("abs_dev")
    if args.vmax is not None:
        vmax = args.vmax
    else:
        # A failed call can sit 2**15 times off the model or more, and a task
        # priced at a nominal 1 gas further still. Leaving them out keeps the
        # scale that of the work charged for, unless there is none.
        done = df.loc[~df["failed"] & ~df["nominal"], "abs_dev"]
        vmax = (df["abs_dev"] if done.empty else done).max()
    ax.scatter(df["gas"], df["mean_ns"],
               s=marker_sizes(df["count"], edges, args),
               c=df["abs_dev"], cmap=DEVIATION_CMAP, norm=Normalize(0, vmax, clip=True),
               edgecolor="none", linewidth=0, alpha=0.9, zorder=3, rasterized=True)

    ax.set_xlabel("Gas", labelpad=1)
    ax.set_ylabel("Mean Latency", labelpad=1)
    # Label every decade from 10 ns to 10 ms; the grid stays on every decade.
    ax.yaxis.set_major_locator(FixedLocator([1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7]))
    ax.yaxis.set_major_formatter(FuncFormatter(format_ns))
    ax.yaxis.set_minor_locator(LogLocator(base=10, subs=(1.0,), numticks=20))
    ax.yaxis.set_minor_formatter(NullFormatter())
    # Horizontal y tick labels.
    plt.setp(ax.get_yticklabels(), rotation=0, va="center")
    ax.grid(True, which="major", color="#e0e0e0", linewidth=0.4)
    ax.yaxis.grid(True, which="minor", color="#e0e0e0", linewidth=0.4)
    ax.set_axisbelow(True)

    handles = ax.get_legend_handles_labels()[0] + size_legend_handles(edges, args)
    ax.legend(handles=handles, loc="upper left", fontsize=LEGEND_FONTSIZE,
              borderaxespad=0.2, labelspacing=0.3)

    fig.tight_layout(pad=0.2)
    # Labels are placed in display space, so only after the layout is final.
    if args.label_top > 0:
        label_outliers(ax, df, args)

    out = args.out.with_suffix(f".{args.format}")
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, dpi=SAVE_DPI)
    plt.close(fig)
    print(f"{len(df)} rows, {df['name'].nunique()} names, model {k:.4g} ns/gas -> {out}")


if __name__ == "__main__":
    main()
