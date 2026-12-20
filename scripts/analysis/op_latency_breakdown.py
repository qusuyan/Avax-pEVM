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

Several files of the same transactions, recorded in separate runs, can be
given in place of one. Each is converted to Parquet (see below), and every
line, a row of a transaction, is then averaged over the runs into one file
of the same form, which is broken down as one run would be: its count, which
every run must agree on, its nanos and its sumsq are the runs' means. (The
mean sumsq is the mean square of the runs' samples, not the square of the
mean sample, which the runs cannot give: so the breakdown's B and D1 count
the samples' run-to-run variance, and nothing else does.) The averaged file
also keeps, for every line, the variance of its nanos over the runs, and next
to it a file of the variance of every transaction's time over the runs, both
unbiased; the report then also prints how far the runs differ, which the
averaging leaves out of the breakdown up to a part of 1/runs.

Transaction i took T_i and was charged G_i gas for the work profiled. At k
nanoseconds per gas (see --k-method; by default the total time over the
total gas of the instructions that only compute, so that their deviations
add up to 0: execution is priced right on average for the instructions whose
gas pays for nothing else, and every other row, such as SSTORE, LOG or a
transaction's intrinsic gas, whose gas also pays for work after execution,
or a storage read, deviates from that), its misalignment is
E_i = T_i - k*G_i.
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
pairs gives each row its side of every pair it is in. B, D1 and D2 add up to
sum_i V_i^2, whatever k is; only the rest depends on k. The report lists, for
every way of choosing k that --k-method offers, the k it gives, the sum of
E_i^2 and of |E_i| that it leaves, and the share of the sum of E_i^2 that
depends on k.

The work is done by DuckDB, on every core. A CSV file is first converted to
Parquet, in order, by default next to it with the extension .parquet; the
Parquet file records the CSV file's size and time of modification, and is
used in place of converting again while they match. A Parquet file, such as
one so made, can also be given in place of the CSV file. Every transaction's
T, G, E, D and V are kept in memory while reporting, about 56 bytes each, and
memory peaks at two to three times that. The rows and transactions can be
written out, as Parquet, or as CSV if the path does not end in .parquet.

    op_latency_breakdown.py [--k NS_PER_GAS | --k-method METHOD] [--top N]
        [--parquet PATH] [--merged PATH] [--rows-out PATH] [--txs-out PATH]
        FILE [FILE ...]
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
# Instructions that read or write state, or whose work goes on past the
# instruction (frames, logs): every other instruction only computes.
STATE_OPS = {
    "SLOAD", "SSTORE", "BALANCE", "SELFBALANCE", "EXTCODESIZE", "EXTCODECOPY", "EXTCODEHASH", "BLOCKHASH",
    "CALL", "CALLCODE", "DELEGATECALL", "STATICCALL", "CREATE", "CREATE2", "SELFDESTRUCT",
    "LOG0", "LOG1", "LOG2", "LOG3", "LOG4",
}  # fmt: skip
K_METHODS = {
    "median": "median ns per gas of a sample, over rows that cost gas and are not errors",
    "gas-median": "the same median, each sample weighted by its gas",
    "rate": "total time over total gas, of rows that cost gas and are not errors",
    "compute-rate": "the same, of instructions that only compute (not state access, calls or logs)",
    "ls": "the least sum of E_i^2: sum T_i*G_i / sum G_i^2",
    "l1": "the least sum of |E_i|: the median of T_i/G_i, each transaction weighted by G_i",
}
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


def is_compute_row(name):
    """Whether the row with the given name times an instruction that only
    computes: neither accesses state nor does work past itself."""
    return row_kind(name) == "instructions" and name not in STATE_OPS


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
    # The rejects of an earlier file on this connection would be taken for this one's.
    con.execute("DROP TABLE IF EXISTS reject_errors")
    con.execute("DROP TABLE IF EXISTS reject_scans")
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


def parquet_kv(con, path, key):
    """The value recorded under key in the Parquet file at path, or None."""
    try:
        rows = con.execute(
            f"SELECT decode(value) FROM parquet_kv_metadata({sql_str(path)}) WHERE decode(key) = {sql_str(key)}"
        ).fetchall()
    except duckdb.Error:
        return None
    return rows[0][0] if rows else None


def parquet_source(con, path):
    """The source stamp recorded in the Parquet file at path, or None."""
    return parquet_kv(con, path, "source")


def merged_path(paths):
    """Where the lines of the files at paths are averaged by default: next to
    the first, named for what their names share."""
    stems = [os.path.splitext(os.path.basename(p))[0] for p in paths]
    prefix = os.path.commonprefix(stems).rstrip("-_. ") or "op_latency"
    return os.path.join(os.path.dirname(os.path.abspath(paths[0])), f"{prefix}-mean.parquet")


def noise_path(merged):
    """The file of the transactions' run-to-run variance, next to the
    averaged lines at merged."""
    return os.path.splitext(merged)[0] + "-txvar.parquet"


def last_tx(con, path):
    """The (block, index) of the last transaction of the Parquet file at path."""
    return con.execute(
        f'''SELECT block, "index" FROM read_parquet({sql_str(path)}, file_row_number = true)
        ORDER BY file_row_number DESC LIMIT 1'''
    ).fetchone()


def merge(con, parquets, out, chunk_lines=50_000_000):
    """Averages the lines of the Parquet files of the runs at parquets into
    one at out, with the variance of every line's nanos over the runs, and
    writes the variance of every transaction's time over the runs next to it
    (noise_path), unless both were made from the runs as they are. Only the
    transactions that every run has are kept: a run cut short is cut short
    at a transaction. Each transaction's lines keep the order of the first
    run's."""
    R = len(parquets)
    stamp = "|".join(source_stamp(p) for p in parquets)
    noise = noise_path(out)
    if all(os.path.exists(f) and parquet_source(con, f) == stamp for f in [out, noise]):
        return
    ends = [last_tx(con, p) for p in parquets]
    if any(e is None for e in ends):
        raise ValueError("a run has no lines")
    end = min(ends)
    lo, hi, n = con.execute(f"SELECT min(block), max(block), count(*) FROM read_parquet({sql_str(parquets[0])})").fetchone()
    hi = min(hi, end[0])
    step = max(1, int(chunk_lines * (hi - lo + 1) / max(n, 1)))
    tmp = tempfile.mkdtemp(prefix=".op_latency_merge_", dir=os.path.dirname(os.path.abspath(out)))
    try:
        lines, txs = [], []
        for start in range(lo, hi + 1, step):
            stop = min(start + step, hi + 1)
            keep = f'block >= {start} AND block < {stop} AND (block < {end[0]} OR "index" <= {end[1]})'
            con.execute(
                "CREATE OR REPLACE TEMP TABLE u AS "
                + " UNION ALL ".join(
                    f'''SELECT {j} AS run, block, "index", "row", gas, "count", nanos, sumsq, file_row_number AS rn
                    FROM read_parquet({sql_str(p)}, file_row_number = true) WHERE {keep}'''
                    for j, p in enumerate(parquets)
                )
            )
            bad = con.execute(
                f'''SELECT block, "index", "row", gas, count(DISTINCT run), count(*), min("count"), max("count")
                FROM u GROUP BY block, "index", "row", gas
                HAVING count(*) <> {R} OR count(DISTINCT run) <> {R} OR min("count") <> max("count")
                ORDER BY block, "index" LIMIT 1'''
            ).fetchone()
            if bad:
                block, index, row, gas, runs, n_lines, lo_n, hi_n = bad
                raise ValueError(
                    f"transaction {index} of block {block}: row {row} at gas {gas} is in {runs} of the {R} runs, "
                    f"on {n_lines} lines, with counts {lo_n} to {hi_n}: the runs must record the same rows"
                )
            lines.append(os.path.join(tmp, f"lines-{len(lines)}.parquet"))
            con.execute(
                f'''COPY (
                    SELECT block, "index", "row", gas, min("count") AS "count", avg(nanos) AS nanos, avg(sumsq) AS sumsq,
                        var_samp(nanos) AS nanos_var
                    FROM u GROUP BY block, "index", "row", gas
                    ORDER BY block, "index", min(CASE WHEN run = 0 THEN rn END)
                ) TO {sql_str(lines[-1])} (FORMAT parquet)'''
            )
            txs.append(os.path.join(tmp, f"txs-{len(txs)}.parquet"))
            con.execute(
                f'''COPY (
                    SELECT block, "index", var_samp(t) AS t_var
                    FROM (SELECT run, block, "index", sum(nanos) AS t FROM u GROUP BY run, block, "index")
                    GROUP BY block, "index" ORDER BY block, "index"
                ) TO {sql_str(txs[-1])} (FORMAT parquet)'''
            )
        con.execute("DROP TABLE IF EXISTS u")
        kv = f"KV_METADATA {{source: {sql_str(stamp)}, runs: {sql_str(str(R))}}}"
        for parts, path in [(lines, out), (txs, noise)]:
            files = "[" + ", ".join(sql_str(f) for f in parts) + "]"
            con.execute(
                f"COPY (SELECT * FROM read_parquet({files})) TO {sql_str(path + '.tmp')} (FORMAT parquet, COMPRESSION zstd, {kv})"
            )
        for path in [noise, out]:
            os.replace(path + ".tmp", path)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def analyze(paths, k=0.0, parquet=None, merged=None, k_method="compute-rate"):
    """Returns the breakdown of the file at paths, CSV or Parquet, or of the
    lines of the files at paths averaged over them: a dict of the totals, a
    DataFrame of its rows and one of its transactions. A CSV file is first
    converted to Parquet, at parquet for a single file, by default its path
    with the extension .parquet, unless that was made from it as it is.
    Several files are averaged into a Parquet file at merged, by default
    merged_path(paths), unless that was made from them as they are."""
    paths = [paths] if isinstance(paths, str) else list(paths)
    if parquet and len(paths) > 1:
        raise ValueError("parquet names where to convert a single file")
    if len(paths) > 1:
        merged = merged or merged_path(paths)
    elif merged:
        raise ValueError("merged names where to average several files")
    first = paths[0] if paths[0].endswith(".parquet") else parquet or os.path.splitext(paths[0])[0] + ".parquet"
    # What does not fit in memory spills next to the (first) Parquet file.
    tmp = tempfile.mkdtemp(prefix=".op_latency_duckdb_", dir=os.path.dirname(os.path.abspath(merged or first)))
    con = duckdb.connect(config={"temp_directory": tmp})
    try:
        parquets = []
        for path in paths:
            if not path.endswith(".parquet"):
                pq = parquet or os.path.splitext(path)[0] + ".parquet"
                if not os.path.exists(pq) or parquet_source(con, pq) != source_stamp(path):
                    to_parquet(con, path, pq)
                path = pq
            parquets.append(path)
        noise = None
        if len(parquets) > 1:
            merge(con, parquets, merged)
            path, noise = merged, noise_path(merged)
        else:
            path = parquets[0]
            if parquet_kv(con, path, "runs") is not None and os.path.exists(noise_path(path)):
                noise = noise_path(path)  # An averaged file, given again.
        return _analyze(con, path, k, k_method, noise)
    finally:
        con.close()
        shutil.rmtree(tmp, ignore_errors=True)


def _analyze(con, path, k, k_method="compute-rate", noise=None):
    if k_method not in K_METHODS:
        raise ValueError(f"k method {k_method!r}: want one of {', '.join(K_METHODS)}")
    # Every query below orders what it needs.
    con.execute("SET preserve_insertion_order = false")
    has_var = "nanos_var" in con.execute(f"SELECT * FROM read_parquet({sql_str(path)}) LIMIT 0").df().columns
    con.execute(
        f"""CREATE VIEW lines AS
        SELECT block, "index" AS idx, "row" AS name, gas AS file_gas, "count" AS n, nanos, sumsq,
            {"nanos_var" if has_var else "NULL::DOUBLE"} AS nanos_var, file_row_number AS rn
        FROM read_parquet({sql_str(path)}, file_row_number = true)"""
    )

    # The rows' totals, in the order first seen.
    rows = con.execute(
        """SELECT name, file_gas, sum(n)::DOUBLE AS N, count(*) AS txs, sum(nanos) AS nanos, sum(sumsq) AS sumsq,
            sum(nanos_var) AS nanos_var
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

    rs = pd.DataFrame(
        {"rid": np.arange(R), "name": names, "file_gas": rows["file_gas"], "gas": np.array(gas_int, dtype=np.int64), "mean": mean}
    )
    con.register("rs", rs)
    con.execute("CREATE TEMP TABLE line_rows AS SELECT * FROM rs")
    # Nothing here depends on k: a line's deviation is n * (mean - k * gas).
    con.execute(
        """CREATE VIEW dv AS
        SELECT l.block, l.idx, l.rn, l.n, l.nanos, r.rid, r.gas, r.mean, l.nanos - l.n * r.mean AS v
        FROM lines l JOIN line_rows r ON l.name = r.name AND l.file_gas = r.file_gas"""
    )

    # The transactions, checked to be in order, each a run of lines with
    # every row at most once. (A distinct count per transaction would keep
    # every line in memory; a plain grouping can spill to disk.)
    con.execute(
        """CREATE TEMP TABLE tx AS
        SELECT block, idx, sum(nanos) AS t_ns, sum(n * gas)::BIGINT AS gas, sum(v) AS v_ns,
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

    tv = con.execute("SELECT t_ns, gas::DOUBLE AS g, v_ns FROM tx ORDER BY block, idx").df()
    T, G, Vt = (tv[c].to_numpy(dtype=np.float64) for c in ["t_ns", "g", "v_ns"])
    ks = k_candidates(names, gas, mean, N, nanos, T, G)
    if not k:
        k = ks[k_method]
        if not np.isfinite(k):
            raise ValueError(f"no rows for k method {k_method}")
    k_table = pd.DataFrame(
        [
            {
                "method": m,
                "k": kc,
                "sum_e2": float(np.dot(T - kc * G, T - kc * G)),
                "sum_abs_e": float(np.abs(T - kc * G).sum()),
            }
            for m, kc in [*ks.items(), *([] if k in ks.values() else [("given", k)])]
        ]
    ).set_index("method")
    k_table["k_share"] = 1 - float(np.dot(Vt, Vt)) / k_table["sum_e2"]
    delta = mean - k * gas
    terms = {t: np.zeros(R) for t in TERMS}
    terms["A"] = N * delta**2
    terms["B"] = np.maximum(N - 1, 0) * var

    # The rows' parts of the terms over transactions, d being a line's
    # deviation and tx_d = D_i = T_i - V_i - k*G_i its transaction's. (SQL
    # names ignore case: d and D would be one.)
    by_row = con.execute(
        """SELECT rid,
            sum((n * n - n)::DOUBLE * dl * dl) AS C1,
            sum(d * (tx_d - d)) AS C2,
            sum(v * v) AS D1,
            sum(v * (tx_v - v)) AS D2,
            sum(2 * d * v) AS E1,
            sum(d * (tx_v - v) + v * (tx_d - d)) AS E2
        FROM (
            SELECT x.rid, x.n, x.v, x.mean - $k * x.gas AS dl, x.n * (x.mean - $k * x.gas) AS d,
                t.t_ns - t.v_ns - $k * t.gas AS tx_d, t.v_ns AS tx_v
            FROM dv x JOIN tx t USING (block, idx)
        ) GROUP BY rid ORDER BY rid""",
        {"k": k},
    ).df()
    for t in ["C1", "C2", "D1", "D2", "E1", "E2"]:
        terms[t][by_row["rid"].to_numpy()] = by_row[t].to_numpy()
    # Sum_i Sum_r V_ir^2, less B.
    terms["D1"] -= terms["B"]

    noise_join = f"LEFT JOIN read_parquet({sql_str(noise)}) n ON n.block = tx.block AND n.\"index\" = tx.idx" if noise else ""
    txs_df = con.execute(
        f"""SELECT tx.block, tx.idx AS "index", t_ns, gas, t_ns - $k * gas AS e_ns, t_ns - v_ns - $k * gas AS d_ns, v_ns
            {", n.t_var AS t_var_ns2" if noise else ""}
        FROM tx {noise_join} ORDER BY tx.block, tx.idx""",
        {"k": k},
    ).df()
    if noise and txs_df["t_var_ns2"].isna().any():
        raise ValueError(f"{noise}: a transaction has no variance over the runs")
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
            **({"run_variance_ns2": rows["nanos_var"].to_numpy(dtype=np.float64)} if has_var else {}),
            **terms,
        }
    )
    runs = parquet_kv(con, path, "runs")
    totals = {
        "k": k,
        "txs": len(txs_df),
        "time": time,
        "gas": total_gas,
        "sumsq": float(np.dot(E, E)),
        **{t: float(terms[t].sum()) for t in TERMS},
        "k_method": k_method if k == ks[k_method] else "given",
        "k_table": k_table,
        "runs": int(runs) if runs else 1,
    }
    return totals, rows_df, txs_df


def k_candidates(names, gas, mean, N, nanos, T, G):
    """The k of every method in K_METHODS, given the rows' names, gas, mean
    latencies, sample counts and total latencies, and the transactions' T
    and G."""
    err = np.array([is_error_row(n) for n in names], dtype=bool)
    ok = (gas > 0) & (N > 0) & ~err
    compute = ok & np.array([is_compute_row(n) for n in names], dtype=bool)
    rate = (mean / np.where(gas > 0, gas, 1))[ok]
    pos = G > 0
    ks = {
        "median": weighted_median(rate, N[ok]),
        "gas-median": weighted_median(rate, (N * gas)[ok]),
        "rate": float(nanos[ok].sum() / (N * gas)[ok].sum()),
        "compute-rate": float(nanos[compute].sum() / (N * gas)[compute].sum()) if compute.any() else np.nan,
        "ls": float(np.dot(T, G) / np.dot(G, G)),
        "l1": weighted_median(T[pos] / G[pos], G[pos]),
    }
    return ks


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


def noise_tables(totals, rows_df, txs_df, top):
    """The run-to-run variance of an averaged file, or None: a dict of its
    totals, and a DataFrame of the top rows by name."""
    if "t_var_ns2" not in txs_df or "run_variance_ns2" not in rows_df:
        return None
    tx_var = float(txs_df["t_var_ns2"].sum())
    line_var = float(rows_df["run_variance_ns2"].sum())
    T = txs_df["t_ns"].to_numpy()
    sd = np.sqrt(txs_df["t_var_ns2"].to_numpy())
    head = {
        "tx_var": tx_var,
        "tx_var_over_sumsq": tx_var / totals["sumsq"] if totals["sumsq"] else np.nan,
        "tx_rms": math.sqrt(tx_var / len(T)) if len(T) else np.nan,
        "rel": float(sd.sum() / T.sum()) if T.sum() else np.nan,
        "line_var": line_var,
        "cross": tx_var - line_var,
    }
    g = rows_df.groupby("name")[["count", "run_variance_ns2"]].sum()
    g = g.reindex(g["run_variance_ns2"].sort_values(ascending=False).index).head(top)
    by_name = pd.DataFrame(
        {
            "count": g["count"],
            "share": g["run_variance_ns2"] / line_var if line_var else np.nan,
            # The RMS run-to-run difference of one sample, were they independent.
            "per_sample_ns": np.sqrt(g["run_variance_ns2"] / g["count"]),
        }
    )
    return head, by_name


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
    kt = totals["k_table"]
    print(f"k by method (this report: {totals['k_method']}); ΣE², Σ|E| relative to the least; k-dependent share of ΣE²", file=out)
    print(
        pd.DataFrame(
            {
                "k ns/gas": kt["k"].map("{:.4f}".format),
                "ΣE²": (kt["sum_e2"] / kt["sum_e2"].min()).map("{:.4f}".format),
                "Σ|E|": (kt["sum_abs_e"] / kt["sum_abs_e"].min()).map("{:.4f}".format),
                "Σ|E|/ΣT": (kt["sum_abs_e"] / totals["time"]).map(pct),
                "k-dependent": kt["k_share"].map(pct),
            }
        ).to_string(),
        file=out,
    )
    print(file=out)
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
    noise = noise_tables(totals, rows_df, txs_df, top)
    if noise is not None:
        nhead, by_name = noise
        R = totals["runs"]
        print(f"\nrun-to-run variance, over {R} runs (unbiased, of one run)", file=out)
        print(
            f"Σ_i Var(T_i) {nhead['tx_var']:.4g} ns², {pct(nhead['tx_var_over_sumsq'])} of this ΣE²; "
            f"left in the mean of {R} runs: {nhead['tx_var'] / R:.4g} ns² ({pct(nhead['tx_var_over_sumsq'] / R)}); "
            f"RMS {nhead['tx_rms']:.1f} ns per transaction, {pct(nhead['rel'])} of its time (time-weighted)",
            file=out,
        )
        print(
            f"Σ over lines of Var(S_ir) {nhead['line_var']:.4g} ns² ({pct(nhead['line_var'] / nhead['tx_var'] if nhead['tx_var'] else np.nan)} "
            f"of Σ_i Var(T_i)); the rest, {nhead['cross']:.4g} ns², is lines of a transaction varying together",
            file=out,
        )
        print("\nrun-to-run variance by row, every gas cost pooled (share of Σ over lines of Var(S_ir))", file=out)
        print(by_name.assign(share=by_name["share"].map(pct), per_sample_ns=by_name["per_sample_ns"].map("{:.1f}".format)).to_string(), file=out)


def write_table(df, path):
    """Writes df to a Parquet file at path, or a CSV file if path does not end
    in .parquet, every float in as few digits as tell it apart, on every
    core."""
    con = duckdb.connect()
    con.register("df", df)
    fmt = "FORMAT parquet, COMPRESSION zstd" if path.endswith(".parquet") else "HEADER, DELIMITER ','"
    con.execute(f"COPY df TO {sql_str(path)} ({fmt})")
    con.close()


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("files", nargs="+", metavar="FILE", help="the CSV file, or a Parquet file made from one; or several, of separate runs, to average")
    p.add_argument("--k", type=float, default=0.0, help="nanoseconds per gas to measure misalignment against; 0 for the k of --k-method")
    p.add_argument(
        "--k-method",
        choices=list(K_METHODS),
        default="compute-rate",
        help="how to choose k when --k is 0 (default compute-rate): " + "; ".join(f"{m}, {d}" for m, d in K_METHODS.items()),
    )
    p.add_argument("--top", type=int, default=30, help="rows, and transactions, to list")
    p.add_argument("--parquet", help="where to convert a single CSV file to Parquet; by default its path with the extension .parquet")
    p.add_argument("--merged", help="where to average several files; by default next to the first, named for what their names share, with -mean.parquet")
    p.add_argument("--rows-out", help="if set, write every row's statistics and its part of each term (ns²) to this Parquet (or, without .parquet, CSV) file")
    p.add_argument("--txs-out", help="if set, write every transaction's misalignment to this Parquet (or, without .parquet, CSV) file")
    a = p.parse_args(argv)
    totals, rows_df, txs_df = analyze(a.files, a.k, a.parquet, a.merged, a.k_method)
    report(sys.stdout, totals, rows_df, txs_df, a.top)
    if a.rows_out:
        write_table(rows_df, a.rows_out)
    if a.txs_out:
        write_table(txs_df, a.txs_out)


if __name__ == "__main__":
    main()
