#!/usr/bin/env python3
"""Break down the misalignment of gas with time in a per-instruction latency
profile, as the C-Chain reexecution benchmark's --op-latency-output-file
writes it (see tests/reexecute/c/README.md).

The file has one line for each row of each transaction:

    block,index,row,gas,count,nanos,sumsq

where a row is a name, such as SLOAD or TX_CODE, and a gas cost; and count,
nanos and sumsq are the number of the row's samples in the transaction, their
total latency and the sum of the squares of their latencies, net of
measurement. A file that does not end with a line ending was cut short: its
cut line is left out, and so is the transaction of its last whole line, which
may be missing lines.

Transaction i took T_i and was charged G_i gas for the work profiled. At k
nanoseconds per gas (by default the overall ratio of time to gas), its
misalignment is E_i = T_i - k*G_i. Row r has N_r samples of mean
mu_r and sample variance s_r^2, and costs c_r gas, so it
deviates from k by delta_r = mu_r - k*c_r. Transaction i has n_ir samples of
row r, totalling S_ir, which vary from their mean by V_ir = S_ir - n_ir*mu_r,
so that

    E_i = D_i + V_i, with D_i = sum_r n_ir*delta_r and V_i = sum_r V_ir,

and sum_i E_i^2 is the sum of

    A  = sum_r N_r*delta_r^2                       rows deviating
    B  = sum_r (N_r-1)*s_r^2                       samples varying
    C1 = sum_i sum_r (n_ir^2-n_ir)*delta_r^2       a deviating row repeated in a tx
    C2 = sum_i sum_{r!=s} n_ir*n_is*delta_r*delta_s  deviating rows together in a tx
    D1 = sum_i sum_r V_ir^2 - B                    a row's samples in a tx varying together
    D2 = sum_i sum_{r!=s} V_ir*V_is                rows' samples in a tx varying together
    E1 = 2*sum_i sum_r n_ir*delta_r*V_ir           a deviating row varying in a tx
    E2 = 2*sum_i sum_{r!=s} n_ir*delta_r*V_is      a deviating row with others varying

Each term is also attributed to rows, adding up to it exactly: a term over
pairs gives each row its side of every pair it is in.

The file is read twice, in chunks, so that it need not fit in memory; every
transaction's T, G, E, D and V are kept, about 56 bytes each, and memory peaks
at two to three times that while reporting.

    op_latency_breakdown.py [--k NS_PER_GAS] [--top N] [--chunk-lines N]
        [--rows-csv PATH] [--txs-csv PATH] FILE
"""

import argparse
import io
import math
import os
import sys

import numpy as np
import pandas as pd

TERMS = ["A", "B", "C1", "C2", "D1", "D2", "E1", "E2"]
TAIL_FRACTIONS = [1e-5, 1e-4, 1e-3, 1e-2, 0.1, 0.5]
DTYPES = {
    "block": np.int64,
    "index": np.int64,
    "row": "category",
    "gas": np.int64,
    "count": np.int64,
    "nanos": np.float64,
    "sumsq": np.float64,
}


def row_kind(name):
    """The kind of the row with the given name."""
    if name.startswith("PRECOMPILE_"):
        return "precompiles"
    if name.endswith("_OOG"):
        return "calls out of gas"
    if name.endswith("_COLLISION"):
        return "creation collisions"
    if name == "CODE_DEPOSIT":
        return "code deposits"
    if name.startswith("TX_"):
        return "transactions"
    if name.endswith("_TASK"):
        return "tasks"
    return "instructions"


class _Limited(io.RawIOBase):
    """Reads the first n bytes of a file."""

    def __init__(self, f, n):
        self.f, self.left = f, n

    def readable(self):
        return True

    def readinto(self, b):
        n = self.f.readinto(memoryview(b)[: min(len(b), self.left)])
        self.left -= n or 0
        return n


def whole_lines(path):
    """Returns the length of the file up to its last line ending, and whether
    that is all of it."""
    size = os.path.getsize(path)
    with open(path, "rb") as f:
        pos = size
        while pos > 0:
            start = max(0, pos - (1 << 16))
            f.seek(start)
            nl = f.read(pos - start).rfind(b"\n")
            if nl >= 0:
                end = start + nl + 1
                return end, end == size
            pos = start
    return 0, size == 0


class Rows:
    """Gives every (name, gas) row an id, in the order first seen."""

    def __init__(self):
        self.ids = {}
        self.names = []
        self.gas = []

    def map(self, df):
        """Returns the ids of the rows of df's lines."""
        cats = df["row"].cat.categories
        codes = df["row"].cat.codes.to_numpy().astype(np.int64)
        gas = df["gas"].to_numpy()
        key = codes << 48 | gas
        uniq, inv = np.unique(key, return_inverse=True)
        local = np.empty(len(uniq), dtype=np.int64)
        for j, k in enumerate(uniq):
            name, g = cats[k >> 48], int(k & ((1 << 48) - 1))
            id_ = self.ids.get((name, g))
            if id_ is None:
                id_ = self.ids[(name, g)] = len(self.names)
                self.names.append(name)
                self.gas.append(g)
            local[j] = id_
        return local[inv]


def chunks(path, end, complete, chunk_lines):
    """Yields the file's lines in DataFrames holding whole transactions, all of
    them if complete, else all but the last, which may have been cut."""
    with open(path, "rb") as raw:
        f = io.BufferedReader(_Limited(raw, end), 1 << 22)
        reader = pd.read_csv(f, dtype=DTYPES, chunksize=chunk_lines)
        carry = None
        for df in reader:
            if carry is not None:
                df = pd.concat([carry, df], ignore_index=True)
                # Keep the row column categorical across chunks.
                df["row"] = df["row"].astype("category")
            b, i = df["block"].to_numpy(), df["index"].to_numpy()
            last = len(df) - 1
            start = last
            while start > 0 and b[start - 1] == b[last] and i[start - 1] == i[last]:
                start -= 1
            carry = df.iloc[start:].reset_index(drop=True)
            if start > 0:
                yield df.iloc[:start].reset_index(drop=True)
        if complete and carry is not None and len(carry):
            yield carry


def tx_starts(df, prev):
    """Returns the transaction of each line, numbered from zero within df, and
    the last (block, index), having checked that transactions are in order and
    not repeated, given the previous last. A chunk starts a transaction."""
    b, i = df["block"].to_numpy(), df["index"].to_numpy()
    new = np.r_[True, (b[1:] != b[:-1]) | (i[1:] != i[:-1])]
    pb = np.concatenate([[prev[0]], b[:-1]])
    pi = np.concatenate([[prev[1]], i[:-1]])
    bad = new & ((b < pb) | ((b == pb) & (i <= pi)))
    if bad.any():
        j = int(np.argmax(bad))
        raise ValueError(f"transaction {i[j]} of block {b[j]} out of order or repeated")
    return np.cumsum(new) - 1, (int(b[-1]), int(i[-1]))


def analyze(path, k=0.0, chunk_lines=5_000_000):
    """Returns the breakdown of the file at path: a dict of the totals, a
    DataFrame of its rows and one of its transactions."""
    end, complete = whole_lines(path)

    def lines():
        return chunks(path, end, complete, chunk_lines)

    rows = Rows()

    def grow(a, n):
        return np.concatenate([a, np.zeros(n - len(a))]) if len(a) < n else a

    # Pass 1: the rows' totals.
    tot = {name: np.zeros(0) for name in ["count", "txs", "nanos", "sumsq"]}
    prev = (-1, -1)
    for df in lines():
        r = rows.map(df)
        tx, prev = tx_starts(df, prev)
        R = len(rows.names)
        if len(np.unique(tx * R + r)) != len(df):
            raise ValueError("a transaction has a row twice: out of order or repeated")
        for name, w in [
            ("count", df["count"]),
            ("txs", None),
            ("nanos", df["nanos"]),
            ("sumsq", df["sumsq"]),
        ]:
            w = None if w is None else w.to_numpy(dtype=np.float64)
            tot[name] = grow(tot[name], R) + np.bincount(r, weights=w, minlength=R)
    R = len(rows.names)
    N, nanos = tot["count"], tot["nanos"]
    gas = np.array(rows.gas, dtype=np.float64)
    with np.errstate(invalid="ignore", divide="ignore"):
        mean = np.where(N > 0, nanos / N, 0.0)
        var = np.where(N > 1, np.maximum(0.0, (tot["sumsq"] - mean * nanos) / (N - 1)), 0.0)
    time = float(nanos.sum())
    total_gas = int(sum(int(n) * g for n, g in zip(N, rows.gas)))
    if not k:
        if total_gas == 0:
            raise ValueError("no gas recorded")
        k = time / total_gas
    delta = mean - k * gas
    terms = {t: np.zeros(R) for t in TERMS}
    terms["A"] = N * delta**2
    terms["B"] = np.maximum(N - 1, 0) * var
    # Sum_i Sum_r V_ir^2, less B once the pass is done.
    terms["D1"] = -terms["B"]

    # Pass 2: the transactions.
    out = {name: [] for name in ["block", "index", "t_ns", "gas", "e_ns", "d_ns", "v_ns"]}
    sumsq, prev = 0.0, (-1, -1)
    for df in lines():
        r = rows.map(df)
        tx, prev = tx_starts(df, prev)
        T = int(tx[-1]) + 1
        n = df["count"].to_numpy(dtype=np.float64)
        line_net = df["nanos"].to_numpy(dtype=np.float64)
        d = n * delta[r]
        v = line_net - n * mean[r]
        t_ns = np.bincount(tx, weights=line_net, minlength=T)
        g = np.bincount(tx, weights=df["count"].to_numpy(dtype=np.float64) * gas[r], minlength=T)
        D = np.bincount(tx, weights=d, minlength=T)
        V = np.bincount(tx, weights=v, minlength=T)
        E = t_ns - k * g
        Dt, Vt = D[tx], V[tx]
        for name, w in [
            ("C1", (n * n - n) * delta[r] ** 2),
            ("C2", d * (Dt - d)),
            ("D1", v * v),
            ("D2", v * (Vt - v)),
            ("E1", 2 * d * v),
            ("E2", d * (Vt - v) + v * (Dt - d)),
        ]:
            terms[name] += np.bincount(r, weights=w, minlength=R)
        sumsq += float(np.dot(E, E))
        first = np.flatnonzero(np.r_[True, tx[1:] != tx[:-1]])
        out["block"].append(df["block"].to_numpy()[first])
        out["index"].append(df["index"].to_numpy()[first])
        for name, a in [("t_ns", t_ns), ("gas", g), ("e_ns", E), ("d_ns", D), ("v_ns", V)]:
            out[name].append(a)

    txs_df = pd.DataFrame({name: np.concatenate(a) if a else np.zeros(0) for name, a in out.items()})
    txs_df["gas"] = txs_df["gas"].round().astype(np.int64)
    rows_df = pd.DataFrame(
        {
            "name": rows.names,
            "gas": rows.gas,
            "count": N.astype(np.int64),
            "txs": tot["txs"].astype(np.int64),
            "mean_ns": mean,
            "delta_ns": delta,
            "variance_ns2": var,
            **terms,
        }
    )
    totals = {
        "k": k,
        "txs": len(txs_df),
        "time": time,
        "gas": total_gas,
        "sumsq": sumsq,
        **{t: float(terms[t].sum()) for t in TERMS},
    }
    return totals, rows_df, txs_df


def tail_share(values, fractions):
    """The share of the sum of values held by the given fractions of them with
    the largest values."""
    v = np.sort(np.asarray(values, dtype=np.float64))[::-1]
    total = v.sum()
    cum = np.concatenate([[0.0], np.cumsum(v)])
    out = []
    for f in fractions:
        n = min(math.ceil(f * len(v)), len(v))
        out.append(cum[n] / total if total else 0.0)
    return out


def report_tables(totals, rows_df, txs_df, top):
    """Returns the report's numbers: a dict of the totals it prints, and
    DataFrames of the terms, of the rows by kind and by name (the top by
    |total|), of the tail shares and of the transactions with the largest E²,
    shares being fractions."""
    S = totals["sumsq"]
    E = txs_df["e_ns"].to_numpy()

    def share(v):
        return v / S if S else np.nan

    head = {
        "sum_e": float(E.sum()),
        "terms_over_sumsq": share(sum(totals[t] for t in TERMS)),
        "rms_e": math.sqrt(S / totals["txs"]) if totals["txs"] else np.nan,
    }
    terms = pd.DataFrame({"ns²": [totals[t] for t in TERMS], "share": [share(totals[t]) for t in TERMS]}, index=TERMS)

    df = rows_df.assign(time=rows_df["mean_ns"] * rows_df["count"], gas_total=rows_df["gas"] * rows_df["count"])
    groups = {}
    for title, key, limit in [("kind", df["name"].map(row_kind), None), ("name", df["name"], top)]:
        g = df.groupby(key)[["count", "time", "gas_total"] + TERMS].sum()
        g["total"] = g[TERMS].sum(axis=1)
        g = g.reindex(g["total"].abs().sort_values(ascending=False).index)
        if limit is not None:
            g = g.head(limit)
        groups[title] = pd.DataFrame(
            {
                "count": g["count"],
                "time": g["time"] / totals["time"] if totals["time"] else np.nan,
                "gas": g["gas_total"] / totals["gas"] if totals["gas"] else np.nan,
                **{t: share(g[t]) for t in TERMS + ["total"]},
            }
        )

    values = {
        "E²": E * E,
        "D²": txs_df["d_ns"].to_numpy() ** 2,
        "V²": txs_df["v_ns"].to_numpy() ** 2,
        "T": txs_df["t_ns"].to_numpy(),
        "G": txs_df["gas"].to_numpy(),
    }
    tail = pd.DataFrame(
        [tail_share(v, TAIL_FRACTIONS) for v in values.values()],
        index=list(values),
        columns=[f"{100 * f:g}%" for f in TAIL_FRACTIONS],
    )

    order = np.argsort(-(E * E), kind="stable")[:top]
    worst = txs_df.iloc[order].reset_index(drop=True)
    worst["share of ΣE²"] = share(worst["e_ns"] ** 2)
    return head, terms, groups["kind"], groups["name"], tail, worst


def report(out, totals, rows_df, txs_df, top):
    head, terms, kinds, names, tail, worst = report_tables(totals, rows_df, txs_df, top)

    def pct(v):
        return "-" if pd.isna(v) else f"{100 * v:.2f}%"

    print(
        f"transactions {totals['txs']}, time {totals['time'] / 1e9:.3f} s, gas {totals['gas']}, "
        f"k {totals['k']:.4f} ns/gas",
        file=out,
    )
    print(
        f"ΣE {head['sum_e']:.4g} ns, ΣE² {totals['sumsq']:.4g} ns² (terms add up to {head['terms_over_sumsq']:.6g} of it), "
        f"RMS E {head['rms_e']:.1f} ns\n",
        file=out,
    )
    print(terms.assign(**{"ns²": terms["ns²"].map("{:.4g}".format), "share": terms["share"].map(pct)}).to_string(), file=out)
    for title, g in [("by kind of row", kinds), ("by row, every gas cost pooled", names)]:
        print(f"\n{title}", file=out)
        print(g.assign(**{c: g[c].map(pct) for c in g.columns if c != "count"}).to_string(), file=out)
    print("\nshare of the sum held by the transactions with the largest values", file=out)
    print(tail.map(pct).to_string(), file=out)
    print("\ntransactions with the largest E²", file=out)
    print(
        worst.assign(**{"share of ΣE²": worst["share of ΣE²"].map(pct)}).to_string(index=False, float_format=lambda v: f"{v:.0f}"),
        file=out,
    )


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("file")
    p.add_argument("--k", type=float, default=0.0, help="nanoseconds per gas to measure misalignment against; 0 for the overall ratio of time to gas")
    p.add_argument("--top", type=int, default=30, help="rows, and transactions, to list")
    p.add_argument("--rows-csv", help="if set, write every row's statistics and its part of each term (ns²) to this CSV file")
    p.add_argument("--txs-csv", help="if set, write every transaction's misalignment to this CSV file")
    p.add_argument("--chunk-lines", type=int, default=5_000_000, help="lines to read at a time")
    a = p.parse_args(argv)
    totals, rows_df, txs_df = analyze(a.file, a.k, a.chunk_lines)
    report(sys.stdout, totals, rows_df, txs_df, a.top)
    if a.rows_csv:
        rows_df.to_csv(a.rows_csv, index=False, float_format="%.17g")
    if a.txs_csv:
        txs_df.to_csv(a.txs_csv, index=False, float_format="%.17g")


if __name__ == "__main__":
    main()
