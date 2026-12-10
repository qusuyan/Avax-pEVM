#!/usr/bin/env python3
"""Break down the misalignment of gas with time in a per-instruction latency
profile, as the C-Chain reexecution benchmark's --op-latency-output-file
writes it (see tests/reexecute/c/README.md).

The file has one line for each row of each transaction:

    block,index,row,gas,count,nanos,sumsq

where a row is a name, such as SLOAD or TX_CODE, and a gas cost; and count,
nanos and sumsq are the number of the row's samples in the transaction, their
total latency and the sum of the squares of their latencies, net of
measurement. The gas of EXECUTE_TASK and VALIDATE_TASK rows is made up, and
is taken to be 0. A file that does not end with a line ending was cut short:
its cut line is left out, and so is the transaction of its last whole line,
which may be missing lines.

Transaction i took T_i and was charged G_i gas for the work profiled. At k
nanoseconds per gas (by default the median over samples of mu_r/c_r, so that
each row counts N_r times, over rows that cost gas and are not errors: calls
out of gas and creation collisions), its misalignment is E_i = T_i - k*G_i.
Row r has N_r samples of mean mu_r and sample variance s_r^2, and costs c_r
gas, so it deviates from k by delta_r = mu_r - k*c_r. Transaction i has n_ir
samples of row r, totalling S_ir, which vary from their mean by
V_ir = S_ir - n_ir*mu_r, so that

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

The work is done by DuckDB, on every core. A CSV file is first converted to
Parquet, in order, by default next to it with the extension .parquet; the
Parquet file records the CSV file's size and time of modification, and is
used in place of converting again while they match. A Parquet file, such as
one so made, can also be given in place of the CSV file. Every transaction's
T, G, E, D and V are kept in memory while reporting, about 56 bytes each, and
memory peaks at two to three times that.

    op_latency_breakdown.py [--k NS_PER_GAS] [--top N] [--parquet PATH]
        [--rows-csv PATH] [--txs-csv PATH] FILE
"""

import argparse
import math
import os
import shutil
import sys
import tempfile

import duckdb
import numpy as np
import pandas as pd

# Rows whose gas in the file is made up: their gas is taken to be 0.
NO_GAS_ROWS = {"EXECUTE_TASK", "VALIDATE_TASK"}
TERMS = ["A", "B", "C1", "C2", "D1", "D2", "E1", "E2"]
TAIL_FRACTIONS = [1e-5, 1e-4, 1e-3, 1e-2, 0.1, 0.5]
CSV_COLUMNS = {
    "block": "BIGINT",
    "index": "BIGINT",
    "row": "VARCHAR",
    "gas": "BIGINT",
    "count": "BIGINT",
    "nanos": "DOUBLE",
    "sumsq": "DOUBLE",
}


def is_error_row(name):
    """Whether the row with the given name times an instruction or
    precompile cut short by an error: a call out of gas or a creation
    collision."""
    return name.endswith("_OOG") or name.endswith("_COLLISION") or name.startswith("PRECOMPILE_OOG_")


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


def last_line(path, end):
    """Returns the line of the file that ends at end, a line ending."""
    with open(path, "rb") as f:
        pos, tail = end - 1, b""
        while pos > 0:
            start = max(0, pos - (1 << 16))
            f.seek(start)
            tail = f.read(pos - start) + tail
            nl = tail.rfind(b"\n")
            if nl >= 0:
                return tail[nl + 1 :]
            pos = start
        return tail


def sql_str(s):
    """s as an SQL string literal."""
    return "'" + s.replace("'", "''") + "'"


def source_stamp(path):
    """The size and time of modification of the file at path, as text."""
    st = os.stat(path)
    return f"{st.st_size}:{st.st_mtime_ns}"


def to_parquet(con, csv_path, parquet_path):
    """Writes the lines of the CSV file at csv_path to a Parquet file at
    parquet_path, in order, leaving out a cut line and the transaction of the
    last whole line before it."""
    end, complete = whole_lines(csv_path)
    keep, cut = "true", b""
    if not complete:
        with open(csv_path, "rb") as f:
            f.seek(end)
            cut = f.read()
        fields = last_line(csv_path, end).split(b",")
        try:
            block, index = int(fields[0]), int(fields[1])
            keep = f'block < {block} OR (block = {block} AND "index" < {index})'
        except (IndexError, ValueError):
            keep = "false"  # The last whole line is the header.
    cols = "{" + ", ".join(f"{sql_str(k)}: {sql_str(v)}" for k, v in CSV_COLUMNS.items()) + "}"
    tmp = parquet_path + ".tmp"
    con.execute(
        f"""COPY (
            SELECT * FROM read_csv({sql_str(csv_path)}, header = true, delim = ',', quote = '', escape = '',
                auto_detect = false, columns = {cols}, store_rejects = true)
            WHERE {keep}
        ) TO {sql_str(tmp)} (FORMAT parquet, COMPRESSION zstd,
            KV_METADATA {{source: {sql_str(source_stamp(csv_path))}}})"""
    )
    # Only a cut line may be malformed, and that is left out.
    for line, text, msg in con.execute("SELECT line, csv_line, error_message FROM reject_errors ORDER BY line").fetchall():
        if complete or text.encode() != cut.rstrip(b"\r"):
            os.remove(tmp)
            raise ValueError(f"{csv_path}: line {line}: {msg}")
    os.replace(tmp, parquet_path)


def parquet_source(con, path):
    """The source stamp recorded in the Parquet file at path, or None."""
    try:
        rows = con.execute(
            f"SELECT decode(value) FROM parquet_kv_metadata({sql_str(path)}) WHERE decode(key) = 'source'"
        ).fetchall()
    except duckdb.Error:
        return None
    return rows[0][0] if rows else None


def analyze(path, k=0.0, parquet=None):
    """Returns the breakdown of the file at path, CSV or Parquet: a dict of
    the totals, a DataFrame of its rows and one of its transactions. A CSV
    file is first converted to Parquet at parquet, by default its path with
    the extension .parquet, unless that was made from it as it is."""
    if not path.endswith(".parquet"):
        parquet = parquet or os.path.splitext(path)[0] + ".parquet"
    # What does not fit in memory spills next to the Parquet file.
    tmp = tempfile.mkdtemp(prefix=".op_latency_duckdb_", dir=os.path.dirname(os.path.abspath(parquet or path)))
    con = duckdb.connect(config={"temp_directory": tmp})
    try:
        if not path.endswith(".parquet"):
            if not os.path.exists(parquet) or parquet_source(con, parquet) != source_stamp(path):
                to_parquet(con, path, parquet)
            path = parquet
        return _analyze(con, path, k)
    finally:
        con.close()
        shutil.rmtree(tmp, ignore_errors=True)


def _analyze(con, path, k):
    # Every query below orders what it needs.
    con.execute("SET preserve_insertion_order = false")
    con.execute(
        f"""CREATE VIEW lines AS
        SELECT block, "index" AS idx, "row" AS name, gas AS file_gas, "count" AS n, nanos, sumsq, file_row_number AS rn
        FROM read_parquet({sql_str(path)}, file_row_number = true)"""
    )

    # The rows' totals, in the order first seen.
    rows = con.execute(
        """SELECT name, file_gas, sum(n)::DOUBLE AS N, count(*) AS txs, sum(nanos) AS nanos, sum(sumsq) AS sumsq
        FROM lines GROUP BY name, file_gas ORDER BY min(rn)"""
    ).df()
    names = rows["name"].tolist()
    R = len(names)
    N, nanos = rows["N"].to_numpy(), rows["nanos"].to_numpy()
    gas_int = [0 if name in NO_GAS_ROWS else int(g) for name, g in zip(names, rows["file_gas"])]
    gas = np.array(gas_int, dtype=np.float64)
    with np.errstate(invalid="ignore", divide="ignore"):
        mean = np.where(N > 0, nanos / N, 0.0)
        var = np.where(N > 1, np.maximum(0.0, (rows["sumsq"].to_numpy() - mean * nanos) / (N - 1)), 0.0)
    time = float(nanos.sum())
    total_gas = sum(int(n) * g for n, g in zip(N, gas_int))
    if not k:
        ok = (gas > 0) & (N > 0) & ~np.array([is_error_row(n) for n in names], dtype=bool)
        k = weighted_median((mean / np.where(gas > 0, gas, 1))[ok], N[ok])
    delta = mean - k * gas
    terms = {t: np.zeros(R) for t in TERMS}
    terms["A"] = N * delta**2
    terms["B"] = np.maximum(N - 1, 0) * var

    rs = pd.DataFrame(
        {"rid": np.arange(R), "name": names, "file_gas": rows["file_gas"], "gas": np.array(gas_int, dtype=np.int64), "mean": mean, "delta": delta}
    )
    con.register("rs", rs)
    con.execute("CREATE TEMP TABLE line_rows AS SELECT * FROM rs")
    con.execute(
        """CREATE VIEW dv AS
        SELECT l.block, l.idx, l.rn, l.n, l.nanos, r.rid, r.gas, r.delta, l.n * r.delta AS d, l.nanos - l.n * r.mean AS v
        FROM lines l JOIN line_rows r ON l.name = r.name AND l.file_gas = r.file_gas"""
    )

    # The transactions, checked to be in order, each a run of lines with
    # every row at most once. (A distinct count per transaction would keep
    # every line in memory; a plain grouping can spill to disk.)
    con.execute(
        """CREATE TEMP TABLE tx AS
        SELECT block, idx, sum(nanos) AS t_ns, sum(n * gas)::BIGINT AS gas, sum(d) AS d_ns, sum(v) AS v_ns,
            min(rn) AS first, max(rn) AS last, count(*) AS lines
        FROM dv GROUP BY block, idx"""
    )
    bad = con.execute(
        """SELECT block, idx FROM (
            SELECT *, lag(block) OVER w AS pb, lag(idx) OVER w AS pi FROM tx WINDOW w AS (ORDER BY first))
        WHERE last - first + 1 <> lines OR block < pb OR (block = pb AND idx <= pi)
        ORDER BY first LIMIT 1"""
    ).fetchall()
    bad = bad or con.execute(
        "SELECT block, idx FROM lines GROUP BY block, idx, name, file_gas HAVING count(*) > 1 LIMIT 1"
    ).fetchall()
    if bad:
        raise ValueError(f"transaction {bad[0][1]} of block {bad[0][0]} out of order or repeated")

    # The rows' parts of the terms over transactions.
    by_row = con.execute(
        """SELECT rid,
            sum((x.n * x.n - x.n)::DOUBLE * x.delta * x.delta) AS C1,
            sum(d * (t.d_ns - d)) AS C2,
            sum(v * v) AS D1,
            sum(v * (t.v_ns - v)) AS D2,
            sum(2 * d * v) AS E1,
            sum(d * (t.v_ns - v) + v * (t.d_ns - d)) AS E2
        FROM dv x JOIN tx t USING (block, idx) GROUP BY rid ORDER BY rid"""
    ).df()
    for t in ["C1", "C2", "D1", "D2", "E1", "E2"]:
        terms[t][by_row["rid"].to_numpy()] = by_row[t].to_numpy()
    # Sum_i Sum_r V_ir^2, less B.
    terms["D1"] -= terms["B"]

    txs_df = con.execute(
        """SELECT block, idx AS "index", t_ns, gas, t_ns - ? * gas AS e_ns, d_ns, v_ns FROM tx ORDER BY block, idx""",
        [k],
    ).df()
    E = txs_df["e_ns"].to_numpy()
    rows_df = pd.DataFrame(
        {
            "name": names,
            "gas": np.array(gas_int, dtype=np.int64),
            "count": N.astype(np.int64),
            "txs": rows["txs"].to_numpy(dtype=np.int64),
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
        "sumsq": float(np.dot(E, E)),
        **{t: float(terms[t].sum()) for t in TERMS},
    }
    return totals, rows_df, txs_df


def weighted_median(values, weights):
    """The median of values, each repeated its weight times: the smallest
    value with at least half the total weight at or below it."""
    if not len(values):
        raise ValueError("no gas recorded")
    order = np.argsort(values, kind="stable")
    cum = np.cumsum(weights[order])
    return float(values[order][np.searchsorted(cum, cum[-1] / 2)])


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


def write_csv(df, path):
    """Writes df to a CSV file at path, every float in as few digits as tell
    it apart, on every core."""
    con = duckdb.connect()
    con.register("df", df)
    con.execute(f"COPY df TO {sql_str(path)} (HEADER, DELIMITER ',')")
    con.close()


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("file", help="the CSV file, or a Parquet file made from one")
    p.add_argument(
        "--k",
        type=float,
        default=0.0,
        help="nanoseconds per gas to measure misalignment against; 0 for the median ns per gas of a sample, over rows that cost gas and are not errors, weighted by count",
    )
    p.add_argument("--top", type=int, default=30, help="rows, and transactions, to list")
    p.add_argument("--parquet", help="where to convert a CSV file to Parquet; by default its path with the extension .parquet")
    p.add_argument("--rows-csv", help="if set, write every row's statistics and its part of each term (ns²) to this CSV file")
    p.add_argument("--txs-csv", help="if set, write every transaction's misalignment to this CSV file")
    a = p.parse_args(argv)
    totals, rows_df, txs_df = analyze(a.file, a.k, a.parquet)
    report(sys.stdout, totals, rows_df, txs_df, a.top)
    if a.rows_csv:
        write_csv(rows_df, a.rows_csv)
    if a.txs_csv:
        write_csv(txs_df, a.txs_csv)


if __name__ == "__main__":
    main()
