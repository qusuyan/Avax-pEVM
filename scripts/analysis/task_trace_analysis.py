#!/usr/bin/env python3
"""Analyze per-task gas/time traces (CORETH_PARALLEL_TASK_TRACE_FILE output).

Stdlib-only (no pandas/numpy/matplotlib on the bench machines).

Inputs:
  --trace   task trace CSV written by blockexecutor.WriteTaskTraces:
            block_number,worker,kind,tx_index,incarnation,claim_gas,end_gas,
            gas_used,reads,start_ns,end_ns,wait_ns,flag
  --ibp     ibp.csv of the repacked block dir that was replayed (used to
            restrict analysis to voluntarily-emitted blocks: forced == 0)
  --start-height  height of ibp.csv block_index 0 (67000001 for the standard
            67M snapshot pipeline)

Outputs (to --out dir):
  report.txt         human-readable distribution summary
  per_block.csv      per-block aggregates
  histograms.json    binned distributions for downstream visualization
  timeline_<h>.json  per-task timelines for a few sample blocks
"""

import argparse
import csv
import json
import math
import os
import sys
from array import array
from collections import defaultdict

PCTS = [1, 5, 10, 25, 50, 75, 90, 95, 99]


def percentiles(sorted_vals, pcts=PCTS):
    n = len(sorted_vals)
    if n == 0:
        return {p: float("nan") for p in pcts}
    out = {}
    for p in pcts:
        idx = min(n - 1, max(0, int(round(p / 100.0 * (n - 1)))))
        out[p] = sorted_vals[idx]
    return out


def fmt_pcts(pd_, unit="", scale=1.0):
    return " ".join(f"p{p}={pd_[p]*scale:.3g}{unit}" for p in PCTS)


def load_voluntary(ibp_path, start_height):
    vol, forced = set(), set()
    with open(ibp_path) as f:
        for row in csv.DictReader(f):
            h = start_height + int(row["block_index"])
            if row["forced"].strip() == "0":
                vol.add(h)
            else:
                forced.add(h)
    return vol, forced


class BlockAgg:
    __slots__ = (
        "height", "wall", "n_exec", "n_exec_blocked", "n_val", "n_val_abort",
        "n_val_stale", "n_ff", "sum_exec_ns", "sum_val_ns", "sum_wait_ns",
        "sum_gas_clock", "sum_gas_used", "workers", "conc_time", "conc_exec_time",
        "gate_pinned_v_ns",
    )

    def __init__(self, height):
        self.height = height
        self.wall = 0
        self.n_exec = self.n_exec_blocked = 0
        self.n_val = self.n_val_abort = self.n_val_stale = 0
        self.n_ff = 0
        self.sum_exec_ns = self.sum_val_ns = self.sum_wait_ns = 0
        self.sum_gas_clock = self.sum_gas_used = 0
        self.workers = set()
        self.conc_time = None       # time spent at task-concurrency k (list)
        self.conc_exec_time = None  # time spent at exec-concurrency k
        self.gate_pinned_v_ns = 0   # union of V-task intervals


def sweep_concurrency(intervals, max_k):
    """Return list t[k] = total ns with exactly k intervals active, k=0..max_k
    (k covers 0..wall span defined by min start / max end)."""
    if not intervals:
        return [0] * (max_k + 1), 0
    events = []
    for s, e in intervals:
        if e > s:
            events.append((s, 1))
            events.append((e, -1))
    if not events:
        return [0] * (max_k + 1), 0
    events.sort()
    t = [0] * (max_k + 1)
    lo = min(s for s, _ in events)
    hi = max(s for s, _ in events)
    cur = 0
    prev = lo
    for ts, d in events:
        if ts > prev:
            t[min(cur, max_k)] += ts - prev
            prev = ts
        cur += d
    return t, hi - lo


def union_len(intervals):
    if not intervals:
        return 0
    ivs = sorted(intervals)
    total = 0
    cs, ce = ivs[0]
    for s, e in ivs[1:]:
        if s > ce:
            total += ce - cs
            cs, ce = s, e
        else:
            ce = max(ce, e)
    total += ce - cs
    return total


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--trace", required=True)
    ap.add_argument("--ibp", required=True)
    ap.add_argument("--start-height", type=int, default=67000001)
    ap.add_argument("--warmup", type=int, default=100,
                    help="skip the first N blocks seen in the trace")
    ap.add_argument("--out", required=True)
    ap.add_argument("--label", default="")
    ap.add_argument("--timeline-blocks", type=int, default=4,
                    help="dump per-task timelines for this many sample voluntary blocks")
    ap.add_argument("--voluntary-only", action="store_true", default=True)
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)
    vol, forced = load_voluntary(args.ibp, args.start_height)

    # Pooled samples (voluntary blocks only, post-warmup).
    exec_ns_per_gas_clock = array("d")   # duration / (end_gas - claim_gas)
    exec_ns_per_gas_used = array("d")    # duration / gas_used
    exec_dur = array("d")
    exec_gas_clock = array("d")
    val_dur = array("d")
    val_reads = array("d")
    val_ns_per_read = array("d")
    wait_ns_all = array("d")

    per_block = {}
    blocks_seen = []          # in file order
    cur_height = None
    cur_rows = []
    timelines_left = args.timeline_blocks
    timeline_dumped = []
    claim_gaps = array("d")   # gaps between consecutive task starts (global order)

    def flush_block(height, rows, skip_samples):
        agg = BlockAgg(height)
        intervals_all = []
        intervals_exec = []
        intervals_val = []
        voluntary = height in vol
        for r in rows:
            kind, flag = r[2], r[12]
            worker = int(r[1])
            claim_gas, end_gas = int(r[5]), int(r[6])
            gas_used, reads = int(r[7]), int(r[8])
            start_ns, end_ns, wait_ns = int(r[9]), int(r[10]), int(r[11])
            dur = end_ns - start_ns
            agg.workers.add(worker)
            agg.sum_wait_ns += wait_ns
            if kind == "E":
                agg.n_exec += 1
                if flag == "blocked":
                    agg.n_exec_blocked += 1
                agg.sum_exec_ns += dur
                gclk = end_gas - claim_gas
                agg.sum_gas_clock += gclk
                agg.sum_gas_used += gas_used
                intervals_all.append((start_ns, end_ns))
                intervals_exec.append((start_ns, end_ns))
                if voluntary and not skip_samples:
                    exec_dur.append(dur)
                    exec_gas_clock.append(gclk)
                    if gclk > 0:
                        exec_ns_per_gas_clock.append(dur / gclk)
                    if gas_used > 0:
                        exec_ns_per_gas_used.append(dur / gas_used)
                    wait_ns_all.append(wait_ns)
            elif kind == "V":
                agg.n_val += 1
                if flag == "abort":
                    agg.n_val_abort += 1
                elif flag == "stale":
                    agg.n_val_stale += 1
                agg.sum_val_ns += dur
                intervals_all.append((start_ns, end_ns))
                intervals_val.append((start_ns, end_ns))
                if voluntary and not skip_samples:
                    val_dur.append(dur)
                    val_reads.append(reads)
                    if reads > 0:
                        val_ns_per_read.append(dur / reads)
                    wait_ns_all.append(wait_ns)
            elif kind == "F":
                agg.n_ff += 1
        w = max(agg.workers) + 1 if agg.workers else 1
        agg.conc_time, span = sweep_concurrency(intervals_all, w)
        agg.conc_exec_time, _ = sweep_concurrency(intervals_exec, w)
        agg.gate_pinned_v_ns = union_len(intervals_val)
        agg.wall = max((e for _, e in intervals_all), default=0)
        per_block[height] = agg
        # Claims are serialized by the least-gas gate, so consecutive task
        # starts (over ALL workers) directly expose the claim cadence: a long
        # gap means the gate admitted nobody for that long.
        if voluntary and not skip_samples:
            starts = sorted(s for s, _ in intervals_all)
            for i in range(1, len(starts)):
                claim_gaps.append(starts[i] - starts[i - 1])
        return agg

    sys.stderr.write("reading trace...\n")
    with open(args.trace) as f:
        rdr = csv.reader(f)
        header = next(rdr)
        n_blocks = 0
        for row in rdr:
            h = int(row[0])
            if h != cur_height:
                if cur_height is not None:
                    skip = n_blocks < args.warmup
                    agg = flush_block(cur_height, cur_rows, skip)
                    blocks_seen.append(cur_height)
                    n_blocks += 1
                    if (not skip and cur_height in vol and timelines_left > 0
                            and agg.n_exec >= 500):
                        dump_timeline(args.out, cur_height, cur_rows)
                        timeline_dumped.append(cur_height)
                        timelines_left -= 1
                cur_height = h
                cur_rows = []
            cur_rows.append(row)
        if cur_height is not None:
            flush_block(cur_height, cur_rows, n_blocks < args.warmup)
            blocks_seen.append(cur_height)

    analyzed = [h for i, h in enumerate(blocks_seen) if i >= args.warmup]
    vol_blocks = [h for h in analyzed if h in vol]
    forced_blocks = [h for h in analyzed if h not in vol]

    rep = []
    L = rep.append
    L(f"=== task trace analysis: {args.label or args.trace} ===")
    L(f"blocks in trace: {len(blocks_seen)} (warmup skipped: {min(args.warmup, len(blocks_seen))})")
    L(f"analyzed: {len(analyzed)} -> voluntary {len(vol_blocks)}, forced {len(forced_blocks)}")
    L("")

    # ---- headline: gas/time ratio distributions (voluntary blocks) ----
    for name, arr, unit in [
        ("EXEC duration ns", exec_dur, "ns"),
        ("EXEC clock gas per task", exec_gas_clock, "gas"),
        ("EXEC ns per clock-gas", exec_ns_per_gas_clock, ""),
        ("EXEC ns per used-gas", exec_ns_per_gas_used, ""),
        ("VALIDATE duration ns", val_dur, "ns"),
        ("VALIDATE recorded reads", val_reads, ""),
        ("VALIDATE ns per read", val_ns_per_read, ""),
        ("scheduler wait ns (per task)", wait_ns_all, "ns"),
    ]:
        s = sorted(arr)
        pd_ = percentiles(s)
        mean = (sum(arr) / len(arr)) if arr else float("nan")
        L(f"{name}: n={len(arr)} mean={mean:.4g} {fmt_pcts(pd_)}")
    L("")

    # dispersion of the exec gas->time rate
    s = sorted(exec_ns_per_gas_clock)
    if s:
        pd_ = percentiles(s)
        L(f"EXEC ns-per-clock-gas dispersion: p90/p10={pd_[90]/max(pd_[10],1e-12):.1f}x "
          f"p99/p1={pd_[99]/max(pd_[1],1e-12):.1f}x")
    L("")

    # inter-claim gaps: how often the gate stalls all workers at once
    s = sorted(claim_gaps)
    if s:
        pd_ = percentiles(s)
        total = sum(claim_gaps)
        n = len(s)
        L(f"inter-claim gaps (consecutive task starts, all workers): n={n} "
          f"mean={total/n:.4g}ns {fmt_pcts(pd_)}")
        # share of total gap time contributed by the largest gaps
        cum = 0.0
        thresholds = {}
        for frac_label, cut in [("top1%", int(n * 0.99)), ("top5%", int(n * 0.95)),
                                ("top10%", int(n * 0.90))]:
            thresholds[frac_label] = sum(s[cut:]) / max(total, 1)
        L("  share of total inter-claim time in largest gaps: "
          + " ".join(f"{k}={v:.0%}" for k, v in thresholds.items()))
    L("")

    # pooled concurrency histogram (voluntary, time-weighted)
    pooled_conc = None
    pooled_exec_conc = None
    for h in vol_blocks:
        a = per_block[h]
        if a.conc_time is None:
            continue
        if pooled_conc is None:
            pooled_conc = [0] * len(a.conc_time)
            pooled_exec_conc = [0] * len(a.conc_exec_time)
        for k in range(min(len(pooled_conc), len(a.conc_time))):
            pooled_conc[k] += a.conc_time[k]
        for k in range(min(len(pooled_exec_conc), len(a.conc_exec_time))):
            pooled_exec_conc[k] += a.conc_exec_time[k]
    if pooled_conc:
        tot = sum(pooled_conc)
        L("[voluntary] time-weighted task concurrency histogram (share of span at k tasks in flight):")
        L("  all tasks: " + " ".join(f"k={k}:{v/tot:.1%}" for k, v in enumerate(pooled_conc)))
        tot2 = sum(pooled_exec_conc)
        L("  exec only: " + " ".join(f"k={k}:{v/tot2:.1%}" for k, v in enumerate(pooled_exec_conc)))
    L("")

    # ---- per-block aggregates ----
    def agg_stats(blocks, title):
        if not blocks:
            L(f"[{title}] no blocks")
            return
        walls, spinfr, vfr, effconc, execconc, deadfr = [], [], [], [], [], []
        reexecfr, ffcnt = [], []
        for h in blocks:
            a = per_block[h]
            if a.wall <= 0:
                continue
            walls.append(a.wall)
            busy = a.sum_exec_ns + a.sum_val_ns
            spinfr.append(a.sum_wait_ns / max(a.sum_wait_ns + busy, 1))
            vfr.append(a.gate_pinned_v_ns / a.wall)
            effconc.append(busy / a.wall)
            execconc.append(a.sum_exec_ns / a.wall)
            deadfr.append(a.conc_time[0] / max(sum(a.conc_time), 1))
            reexecfr.append((a.n_exec - (a.n_exec_blocked)) / max(a.n_val, 1))
            ffcnt.append(a.n_ff)
        for name, vals in [
            ("block wall ns", walls),
            ("spin fraction (wait/(wait+busy))", spinfr),
            ("V-pinned fraction of wall (union of V intervals)", vfr),
            ("effective concurrency (busy/wall)", effconc),
            ("exec concurrency (exec_busy/wall)", execconc),
            ("dead fraction (no task running)", deadfr),
            ("fast-forwards per block", ffcnt),
        ]:
            sv = sorted(vals)
            pd_ = percentiles(sv)
            mean = sum(vals) / len(vals)
            L(f"[{title}] {name}: mean={mean:.4g} {fmt_pcts(pd_)}")
        L("")

    agg_stats(vol_blocks, "voluntary")
    agg_stats(forced_blocks, "forced")

    # ---- per-block csv ----
    with open(os.path.join(args.out, "per_block.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow([
            "height", "voluntary", "wall_ns", "n_exec", "n_exec_blocked",
            "n_val", "n_val_abort", "n_val_stale", "n_ff", "sum_exec_ns",
            "sum_val_ns", "sum_wait_ns", "sum_gas_clock", "sum_gas_used",
            "v_pinned_ns", "conc_time", "conc_exec_time",
        ])
        for h in analyzed:
            a = per_block[h]
            w.writerow([
                h, int(h in vol), a.wall, a.n_exec, a.n_exec_blocked,
                a.n_val, a.n_val_abort, a.n_val_stale, a.n_ff, a.sum_exec_ns,
                a.sum_val_ns, a.sum_wait_ns, a.sum_gas_clock, a.sum_gas_used,
                a.gate_pinned_v_ns,
                ";".join(map(str, a.conc_time)),
                ";".join(map(str, a.conc_exec_time)),
            ])

    # ---- histograms.json (log-binned) ----
    def log_hist(arr, bins=60):
        vals = [v for v in arr if v > 0]
        if not vals:
            return None
        lo, hi = min(vals), max(vals)
        if lo == hi:
            return {"edges": [lo, hi], "counts": [len(vals)]}
        llo, lhi = math.log10(lo), math.log10(hi)
        edges = [10 ** (llo + (lhi - llo) * i / bins) for i in range(bins + 1)]
        counts = [0] * bins
        for v in vals:
            i = min(bins - 1, int((math.log10(v) - llo) / (lhi - llo) * bins))
            counts[i] += 1
        return {"edges": edges, "counts": counts}

    with open(os.path.join(args.out, "histograms.json"), "w") as f:
        json.dump({
            "label": args.label,
            "exec_ns_per_clock_gas": log_hist(exec_ns_per_gas_clock),
            "exec_ns_per_used_gas": log_hist(exec_ns_per_gas_used),
            "exec_dur_ns": log_hist(exec_dur),
            "exec_gas_clock": log_hist(exec_gas_clock),
            "val_dur_ns": log_hist(val_dur),
            "val_reads": log_hist(val_reads),
            "val_ns_per_read": log_hist(val_ns_per_read),
            "wait_ns": log_hist(wait_ns_all),
            "claim_gap_ns": log_hist(claim_gaps),
            "pooled_concurrency_time": pooled_conc,
            "pooled_exec_concurrency_time": pooled_exec_conc,
        }, f)

    report = "\n".join(rep)
    with open(os.path.join(args.out, "report.txt"), "w") as f:
        f.write(report + "\n")
    print(report)
    if timeline_dumped:
        print(f"timelines dumped for blocks: {timeline_dumped}")


def dump_timeline(outdir, height, rows):
    tasks = []
    for r in rows:
        tasks.append({
            "w": int(r[1]), "k": r[2], "tx": int(r[3]), "inc": int(r[4]),
            "cg": int(r[5]), "eg": int(r[6]), "gu": int(r[7]), "rd": int(r[8]),
            "s": int(r[9]), "e": int(r[10]), "wait": int(r[11]), "f": r[12],
        })
    with open(os.path.join(outdir, f"timeline_{height}.json"), "w") as f:
        json.dump({"height": height, "tasks": tasks}, f)


if __name__ == "__main__":
    main()
