#!/usr/bin/env python3
"""Tests of op_latency_breakdown.py, against the terms computed directly from
their definitions.

    python3 scripts/analysis/op_latency_breakdown_test.py
"""

import io
import math
import os
import random
import sys
import tempfile
import unittest

import duckdb
import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import op_latency_breakdown as ob  # noqa: E402

# Gas well past 2^16, as all the gas left in a frame can be, for a call out of gas.
ROWS = [("ADD", 3), ("SLOAD", 2100), ("SLOAD", 100), ("CALL_OOG", 50), ("DELEGATECALL_OOG", 3_000_000), ("PRECOMPILE_0x04", 400), ("EXECUTE_TASK", 1)]


def random_txs(rng, n):
    """Transactions as (block, index, {row: [latency, ...]})."""
    txs = []
    block, index = 5, 0
    for _ in range(n):
        if rng.random() < 0.4:
            block, index = block + rng.randint(1, 3), 0
        samples = {("TX_CODE" if rng.random() < 0.5 else "TX_NO_CODE", 21000): [rng.randint(2000, 5000)]}
        for row in rng.sample(ROWS, rng.randint(0, len(ROWS))):
            # Net of measurement, a cheap sample can be negative.
            samples[row] = [rng.randint(-10, min(row[1], 50_000) * 20 + 40) + rng.random() for _ in range(rng.randint(1, 4))]
        txs.append((block, index, samples))
        index += 1
    return txs


def write(path, txs):
    with open(path, "w") as f:
        f.write("block,index,row,gas,count,nanos,sumsq\n")
        for block, index, samples in txs:
            for (name, gas), xs in samples.items():
                f.write(f"{block},{index},{name},{gas},{len(xs)},{sum(xs)!r},{sum(x * x for x in xs)!r}\n")


def made_up_gas_free(txs):
    """txs with the gas of rows whose gas is made up taken to be 0."""
    return [
        (block, index, {(name, 0 if name in ob.NO_GAS_ROWS else gas): xs for (name, gas), xs in samples.items()})
        for block, index, samples in txs
    ]


def median_k(all_):
    """The median ns per gas over the samples of rows that cost gas and are
    not errors, each sample taking its row's mean."""
    rates = sorted(
        sum(xs) / len(xs) / gas for (name, gas), xs in all_.items() for _ in xs if gas > 0 and not ob.is_error_row(name)
    )
    return rates[math.ceil(len(rates) / 2) - 1]


def brute(txs, k=0.0):
    """The breakdown, from the definitions, of txs whose made-up gas is
    already taken to be 0."""
    all_ = {}
    for _, _, samples in txs:
        for row, xs in samples.items():
            all_.setdefault(row, []).extend(xs)
    time = sum(sum(v) for v in all_.values())
    gas = sum(len(xs) * row[1] for row, xs in all_.items())
    k = k or median_k(all_)
    mu = {row: sum(v) / len(v) for row, v in all_.items()}
    delta = {row: mu[row] - k * row[1] for row in all_}
    var = {}
    for row, xs in all_.items():
        var[row] = sum((x - mu[row]) ** 2 for x in xs) / (len(xs) - 1) if len(xs) > 1 else 0.0
    t = {name: 0.0 for name in ob.TERMS}
    per_row = {row: {name: 0.0 for name in ob.TERMS} for row in all_}
    for row in all_:
        per_row[row]["A"] = len(all_[row]) * delta[row] ** 2
        per_row[row]["B"] = (len(all_[row]) - 1) * var[row]
        per_row[row]["D1"] = -per_row[row]["B"]
    sumsq, errs = 0.0, []
    for block, index, samples in txs:
        n = {row: len(xs) for row, xs in samples.items()}
        V = {row: sum(xs) - n[row] * mu[row] for row, xs in samples.items()}
        T = sum(sum(xs) for xs in samples.values())
        G = sum(n[row] * row[1] for row in samples)
        E = T - k * G
        errs.append((block, index, T, G, E))
        sumsq += E * E
        for r in samples:
            pr = per_row[r]
            pr["C1"] += (n[r] ** 2 - n[r]) * delta[r] ** 2
            pr["D1"] += V[r] ** 2
            pr["E1"] += 2 * n[r] * delta[r] * V[r]
            for s in samples:
                if s == r:
                    continue
                pr["C2"] += n[r] * n[s] * delta[r] * delta[s]
                pr["D2"] += V[r] * V[s]
                # Each side of the pair: r deviating with s varying, and r
                # varying with s deviating.
                pr["E2"] += n[r] * delta[r] * V[s] + V[r] * n[s] * delta[s]
    for row, pr in per_row.items():
        for name in ob.TERMS:
            t[name] += pr[name]
    return dict(k=k, time=time, gas=gas, sumsq=sumsq, terms=t, per_row=per_row, mu=mu, delta=delta, var=var, errs=errs, all=all_)


class BreakdownTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.dir.name, "op_latency.csv")

    def tearDown(self):
        self.dir.cleanup()

    def check(self, txs, got, want):
        totals, rows, errs = got
        S = want["sumsq"]
        self.assertAlmostEqual(totals["k"], want["k"], delta=1e-12 * want["k"])
        self.assertAlmostEqual(totals["time"], want["time"], delta=1e-9 * abs(want["time"]))
        self.assertEqual(totals["gas"], want["gas"])
        self.assertEqual(totals["txs"], len(txs))
        self.assertAlmostEqual(totals["sumsq"], S, delta=1e-9 * S)
        self.assertAlmostEqual(sum(totals[t] for t in ob.TERMS), S, delta=1e-9 * S)
        for name in ob.TERMS:
            self.assertAlmostEqual(totals[name], want["terms"][name], delta=1e-9 * S, msg=name)
        self.assertEqual(len(rows), len(want["all"]))
        for _, r in rows.iterrows():
            row = (r["name"], r["gas"])
            self.assertEqual(r["count"], len(want["all"][row]))
            self.assertEqual(r["txs"], sum(1 for _, _, s in txs if row in s))
            self.assertAlmostEqual(r["mean_ns"], want["mu"][row], delta=1e-9 * abs(want["mu"][row]) + 1e-9)
            self.assertAlmostEqual(r["delta_ns"], want["delta"][row], delta=1e-9 * abs(want["delta"][row]) + 1e-9)
            self.assertAlmostEqual(r["variance_ns2"], want["var"][row], delta=1e-9 * want["var"][row] + 1e-6)
            for name in ob.TERMS:
                self.assertAlmostEqual(r[name], want["per_row"][row][name], delta=1e-9 * S, msg=f"{row} {name}")
        self.assertEqual(len(errs), len(want["errs"]))
        for e, (block, index, T, G, E) in zip(errs.itertuples(), want["errs"]):
            self.assertEqual((e.block, e.index, e.gas), (block, index, G))
            self.assertAlmostEqual(e.t_ns, T, delta=1e-9 * abs(T) + 1e-6)
            self.assertAlmostEqual(e.e_ns, E, delta=1e-9 * abs(T) + 1e-6)
            self.assertAlmostEqual(e.d_ns + e.v_ns, E, delta=1e-9 * abs(T) + 1e-6)

    def test_breakdown(self):
        for seed in range(4):
            rng = random.Random(seed)
            txs = random_txs(rng, 60)
            write(self.path, txs)
            for k in [0.0, 3.25]:
                with self.subTest(seed=seed, k=k):
                    self.check(made_up_gas_free(txs), ob.analyze(self.path, k=k, k_method="median"), brute(made_up_gas_free(txs), k))

    def test_cut_short(self):
        for seed in [10, 14, 15]:
            txs = random_txs(random.Random(seed), 30)
            write(self.path, txs)
            with open(self.path) as f:
                lines = f.read().splitlines()
            for drop in [1, 2]:
                # Cut in the middle of a line: that line is dropped, and with
                # it the transaction of the last whole line, which may be
                # missing lines.
                cut = "\n".join(lines[: len(lines) - drop]) + "\n" + lines[-drop][:4]
                with open(self.path, "w") as f:
                    f.write(cut)
                block, index = map(int, lines[-drop - 1].split(",")[:2])
                kept = made_up_gas_free([tx for tx in txs if (tx[0], tx[1]) < (block, index)])
                with self.subTest(seed=seed, drop=drop):
                    self.check(kept, ob.analyze(self.path, k_method="median"), brute(kept))
            # Cut at a line ending, within the last transaction: that cannot be
            # told from a whole file, so its lines so far are taken as all of it.
            with open(self.path, "w") as f:
                f.write("\n".join(lines[:-1]) + "\n")
            n = len(txs) if len(txs[-1][2]) > 1 else len(txs) - 1
            self.assertEqual(ob.analyze(self.path)[0]["txs"], n)

    def test_out_of_order(self):
        txs = random_txs(random.Random(11), 10)
        last = txs[-1]
        for name, bad in [
            ("repeated", txs + [last]),
            ("earlier index", txs + [(last[0], last[1] - 1, last[2])] if last[1] else txs + [(last[0] - 1, 9, last[2])]),
            ("earlier block", txs + [(txs[0][0] - 1, last[1] + 1, last[2])]),
        ]:
            with self.subTest(name):
                write(self.path, bad)
                with self.assertRaisesRegex(ValueError, "out of order or repeated"):
                    ob.analyze(self.path)
        # A row twice in a transaction.
        write(self.path, txs)
        with open(self.path) as f:
            lines = f.read().splitlines()
        with open(self.path, "w") as f:
            f.write("\n".join(lines + [lines[-1]]) + "\n")
        with self.assertRaisesRegex(ValueError, "out of order or repeated"):
            ob.analyze(self.path)

    def test_malformed(self):
        txs = random_txs(random.Random(16), 10)
        write(self.path, txs)
        with open(self.path) as f:
            lines = f.read().splitlines()
        # A malformed line that was not cut short.
        with open(self.path, "w") as f:
            f.write("\n".join(lines[:5] + ["1,2,ADD"] + lines[5:]) + "\n")
        # The header and four lines come before it.
        with self.assertRaisesRegex(ValueError, "line 6:"):
            ob.analyze(self.path)

    def test_median_k(self):
        # The samples at 1, 1, 2, 2, 5, 5 and 5 ns/gas have their median in
        # MUL, at 2: VALIDATE_TASK, whose gas is made up, and CALL_OOG, an
        # error, are left out, else nine samples of each would bring it down.
        txs = [
            (1, 0, {("ADD", 3): [3.0, 3.0], ("SLOAD", 100): [500.0, 500.0, 500.0], ("VALIDATE_TASK", 1): [1.0] * 9}),
            (1, 1, {("MUL", 5): [10.0, 10.0], ("CALL_OOG", 50): [1.0] * 9}),
        ]
        write(self.path, txs)
        totals, rows, _ = ob.analyze(self.path, k_method="median")
        self.assertEqual(totals["k"], 2.0)
        self.assertEqual(totals["gas"], 2 * 3 + 3 * 100 + 2 * 5 + 9 * 50)
        self.assertEqual(rows.set_index("name").loc["VALIDATE_TASK", "gas"], 0)
        self.assertEqual(ob.weighted_median(np.array([3.0, 1.0, 2.0]), np.array([1.0, 1.0, 2.0])), 2.0)
        self.assertEqual(ob.weighted_median(np.array([1.0, 2.0]), np.array([1.0, 1.0])), 1.0)
        for name, err in [("CALL_OOG", True), ("CREATE2_COLLISION", True), ("PRECOMPILE_OOG_0x01", True), ("PRECOMPILE_0x01", False), ("SLOAD", False)]:
            self.assertEqual(ob.is_error_row(name), err, name)

    def test_parquet(self):
        txs = random_txs(random.Random(17), 20)
        write(self.path, txs)
        parquet = os.path.join(self.dir.name, "op_latency.parquet")
        want = ob.analyze(self.path)
        self.assertTrue(os.path.exists(parquet))
        # The Parquet file is used in place of the CSV file, and in place of
        # converting it again while it is unchanged.
        mtime = os.stat(parquet).st_mtime_ns
        for got in [ob.analyze(parquet), ob.analyze(self.path)]:
            pd.testing.assert_frame_equal(got[1], want[1])
            pd.testing.assert_frame_equal(got[2], want[2])
        self.assertEqual(os.stat(parquet).st_mtime_ns, mtime)
        # Once the CSV file changes, it is converted again.
        write(self.path, txs[:10])
        self.assertEqual(ob.analyze(self.path)[0]["txs"], 10)

    def test_tail_share(self):
        # The top 5% of ten is one value, rounding up, and 25% three.
        self.assertEqual(ob.tail_share(range(1, 11), [0.05, 0.1, 0.25, 1]), [10 / 55, 10 / 55, 27 / 55, 1.0])

    def test_report(self):
        txs = random_txs(random.Random(12), 40)
        # The transaction with the largest |E| has a negative E.
        txs.append((txs[-1][0] + 1, 0, {("TX_CODE", 21000): [1.0], ("DELEGATECALL_OOG", 3_000_000): [5.0]}))
        write(self.path, txs)
        want = brute(made_up_gas_free(txs))
        totals, rows, errs = ob.analyze(self.path, k_method="median")
        S = want["sumsq"]
        head, terms, kinds, names, tail, worst = ob.report_tables(totals, rows, errs, top=3)

        self.assertAlmostEqual(head["rms_e"], math.sqrt(S / len(txs)), delta=1e-9 * math.sqrt(S))
        self.assertAlmostEqual(head["sum_e"], sum(e[4] for e in want["errs"]), delta=1e-6 * math.sqrt(S) * len(txs))
        self.assertAlmostEqual(head["terms_over_sumsq"], 1.0, delta=1e-9)
        for t in ob.TERMS:
            self.assertAlmostEqual(terms.loc[t, "ns²"], want["terms"][t], delta=1e-9 * S)
            self.assertAlmostEqual(terms.loc[t, "share"], want["terms"][t] / S, delta=1e-9)

        # Every kind, from the definitions.
        by_kind = {}
        for row, xs in want["all"].items():
            k = by_kind.setdefault(ob.row_kind(row[0]), {"count": 0, "time": 0.0, "gas": 0, **{t: 0.0 for t in ob.TERMS}})
            k["count"] += len(xs)
            k["time"] += sum(xs)
            k["gas"] += len(xs) * row[1]
            for t in ob.TERMS:
                k[t] += want["per_row"][row][t]
        self.assertEqual(set(kinds.index), set(by_kind))
        self.assertAlmostEqual(kinds["time"].sum(), 1.0, delta=1e-9)
        self.assertAlmostEqual(kinds["gas"].sum(), 1.0, delta=1e-12)
        for name, k in by_kind.items():
            got = kinds.loc[name]
            self.assertEqual(got["count"], k["count"])
            self.assertAlmostEqual(got["time"], k["time"] / want["time"], delta=1e-9)
            self.assertAlmostEqual(got["gas"], k["gas"] / want["gas"], delta=1e-12)
            for t in ob.TERMS:
                self.assertAlmostEqual(got[t], k[t] / S, delta=1e-9, msg=f"{name} {t}")
            self.assertAlmostEqual(got["total"], sum(k[t] for t in ob.TERMS) / S, delta=1e-9)
        # Ordered by |total|.
        self.assertEqual(list(kinds.index), sorted(by_kind, key=lambda n: -abs(sum(by_kind[n][t] for t in ob.TERMS))))

        # The top names by |total|, every gas cost pooled.
        by_name = {}
        for row in want["all"]:
            by_name[row[0]] = by_name.get(row[0], 0.0) + sum(want["per_row"][row][t] for t in ob.TERMS)
        top = sorted(by_name, key=lambda n: -abs(by_name[n]))[:3]
        self.assertEqual(list(names.index), top)
        for n in top:
            self.assertAlmostEqual(names.loc[n, "total"], by_name[n] / S, delta=1e-9)

        values = {
            "E²": [e[4] ** 2 for e in want["errs"]],
            "D²": list(errs["d_ns"] ** 2),
            "V²": list(errs["v_ns"] ** 2),
            "T": [e[2] for e in want["errs"]],
            "G": [e[3] for e in want["errs"]],
        }
        for name, v in values.items():
            for f, got in zip(ob.TAIL_FRACTIONS, tail.loc[name]):
                n = math.ceil(f * len(v))
                self.assertAlmostEqual(got, sum(sorted(v, reverse=True)[:n]) / sum(v), delta=1e-9, msg=f"{name} {f}")

        by_e2 = sorted(want["errs"], key=lambda e: -(e[4] ** 2))[:3]
        self.assertLess(by_e2[0][4], 0)
        self.assertEqual([(e[0], e[1]) for e in by_e2], list(zip(worst["block"], worst["index"])))
        for e, share in zip(by_e2, worst["share of ΣE²"]):
            self.assertAlmostEqual(share, e[4] ** 2 / S, delta=1e-9)

        out = io.StringIO()
        ob.report(out, totals, rows, errs, top=3)
        text = out.getvalue()
        # Shares are printed as percentages.
        for t in ob.TERMS:
            self.assertIn(f"{100 * terms.loc[t, 'share']:.2f}%", text)
        self.assertIn(f"{100 * worst['share of ΣE²'][0]:.2f}%", text)
        for want_text in ["by kind of row", "by row, every gas cost pooled", "transactions with the largest E²", top[0]]:
            self.assertIn(want_text, text)
        self.assertEqual(ob.row_kind("PRECOMPILE_OOG_0x01"), "precompiles")
        self.assertEqual(ob.row_kind("CALL_OOG"), "calls out of gas")
        self.assertEqual(ob.row_kind("CREATE2_COLLISION"), "creation collisions")
        self.assertEqual(ob.row_kind("VALIDATE_TASK"), "tasks")
        self.assertEqual(ob.row_kind("TX_CODE"), "transactions")
        self.assertEqual(ob.row_kind("CODE_DEPOSIT"), "code deposits")

    def test_report_order(self):
        # A row with a large negative total comes first, by |total|.

        rows = pd.DataFrame(
            {
                "name": ["ADD", "SLOAD", "MUL"],
                "gas": [3, 2100, 5],
                "count": [1, 1, 1],
                "txs": [1, 1, 1],
                "mean_ns": [1.0, 1.0, 1.0],
                "delta_ns": [0.0, 0.0, 0.0],
                "variance_ns2": [0.0, 0.0, 0.0],
                **{t: [0.0, 0.0, 0.0] for t in ob.TERMS},
            }
        )
        rows["A"] = [5.0, -20.0, 1.0]
        totals = {"k": 1.0, "txs": 1, "time": 3.0, "gas": 2108, "sumsq": 10.0, **{t: float(rows[t].sum()) for t in ob.TERMS}}
        txs = pd.DataFrame({"block": [1], "index": [0], "t_ns": [3.0], "gas": [2108], "e_ns": [1.0], "d_ns": [1.0], "v_ns": [0.0]})
        _, _, _, names, _, _ = ob.report_tables(totals, rows, txs, top=2)
        self.assertEqual(list(names.index), ["SLOAD", "ADD"])

    def test_main_outputs(self):
        txs = random_txs(random.Random(13), 15)
        write(self.path, txs)
        _, rows, errs = ob.analyze(self.path)
        for ext, read in [(".csv", pd.read_csv), (".parquet", read_parquet)]:
            rows_out, txs_out = (os.path.join(self.dir.name, name + ext) for name in ["rows", "txs"])
            out = io.StringIO()
            stdout, sys.stdout = sys.stdout, out
            try:
                ob.main([self.path, "--rows-out", rows_out, "--txs-out", txs_out])
            finally:
                sys.stdout = stdout
            with self.subTest(ext):
                pd.testing.assert_frame_equal(read(rows_out), rows, check_dtype=False)
                pd.testing.assert_frame_equal(read(txs_out), errs, check_dtype=False)

    def test_k_methods(self):
        # Rows: ADD (3 gas) at 6 and 6 ns, 2 ns/gas; SLOAD (2100) at 4200,
        # 2 ns/gas; MUL (5) at 50, 10 ns/gas; CALL (100) at 1000, 10 ns/gas,
        # not compute; CALL_OOG and EXECUTE_TASK left out of every row rate.
        txs = [
            (1, 0, {("ADD", 3): [6.0, 6.0], ("SLOAD", 2100): [4200.0], ("EXECUTE_TASK", 1): [7.0]}),
            (1, 1, {("MUL", 5): [50.0], ("CALL", 100): [1000.0], ("CALL_OOG", 50): [9.0]}),
        ]
        write(self.path, txs)
        T = np.array([4219.0, 1059.0])
        G = np.array([2106.0, 155.0])
        want = {
            # Samples at 2, 2, 2, 10 and 10 ns/gas, by count; by gas, SLOAD's 2100 of 2211.
            "median": 2.0,
            "gas-median": 2.0,
            "rate": (12 + 4200 + 50 + 1000) / (6 + 2100 + 5 + 100),
            "compute-rate": (12 + 50) / (6 + 5),
            "ls": float(T @ G / (G @ G)),
            # T/G of 2.0033 and 6.8323, weighted 2106 and 155.
            "l1": 4219 / 2106,
        }
        # The default is compute-rate.
        self.assertAlmostEqual(ob.analyze(self.path)[0]["k"], want["compute-rate"], delta=1e-12)
        tables = {}
        for method, k in want.items():
            with self.subTest(method):
                totals, _, errs = ob.analyze(self.path, k_method=method)
                self.assertAlmostEqual(totals["k"], k, delta=1e-12 * k)
                self.assertEqual(totals["k_method"], method)
                tables[method] = totals["k_table"]
        kt = tables["median"]
        for method, k in want.items():
            E = T - k * G
            self.assertAlmostEqual(kt.loc[method, "k"], k, delta=1e-12 * k)
            self.assertAlmostEqual(kt.loc[method, "sum_e2"], float(E @ E), delta=1e-9 * float(E @ E))
            self.assertAlmostEqual(kt.loc[method, "sum_abs_e"], float(np.abs(E).sum()), delta=1e-9)
        # ls and l1 are the least of their sums, over every k.
        for k in np.linspace(0.5, 8, 200):
            E = T - k * G
            self.assertLessEqual(kt.loc["ls", "sum_e2"], float(E @ E) * (1 + 1e-12))
            self.assertLessEqual(kt.loc["l1", "sum_abs_e"], float(np.abs(E).sum()) + 1e-9)
        # The k-dependent share is ΣE² less Σ V_i², which no k changes.
        totals, rows, errs = ob.analyze(self.path, k_method="ls")
        V2 = float((errs["v_ns"] ** 2).sum())
        self.assertAlmostEqual(totals["k_table"].loc["ls", "k_share"], 1 - V2 / totals["sumsq"], delta=1e-12)
        self.assertAlmostEqual(totals["B"] + totals["D1"] + totals["D2"], V2, delta=1e-9 * totals["sumsq"])
        # A given k is listed with the methods.
        totals, _, _ = ob.analyze(self.path, k=3.0)
        self.assertEqual(totals["k_method"], "given")
        self.assertEqual(totals["k_table"].loc["given", "k"], 3.0)
        self.assertTrue(ob.is_compute_row("KECCAK256"))
        for name in ["SLOAD", "LOG3", "STATICCALL", "TX_CODE", "PRECOMPILE_0x01", "CALL_OOG", "EXECUTE_TASK"]:
            self.assertFalse(ob.is_compute_row(name), name)


def read_parquet(path):
    """The Parquet file at path, as a DataFrame (without pyarrow)."""
    return duckdb.sql(f"SELECT * FROM read_parquet({ob.sql_str(path)})").df()


def runs_of(txs, rng, n):
    """n runs of txs: the same rows and counts, every sample's latency
    redrawn about it."""
    return [
        [(b, i, {row: [x * rng.uniform(0.5, 1.5) + rng.uniform(-3, 3) for x in xs] for row, xs in samples.items()}) for b, i, samples in txs]
        for _ in range(n)
    ]


def write_mean(path, runs):
    """Writes the lines of runs averaged over them, as the merge should."""
    R = len(runs)
    with open(path, "w") as f:
        f.write("block,index,row,gas,count,nanos,sumsq\n")
        for txs in zip(*runs):
            block, index = txs[0][0], txs[0][1]
            for row in txs[0][2]:
                xs = [t[2][row] for t in txs]
                nanos = sum(sum(x) for x in xs) / R
                sumsq = sum(sum(v * v for v in x) for x in xs) / R
                f.write(f"{block},{index},{row[0]},{row[1]},{len(xs[0])},{nanos!r},{sumsq!r}\n")


def var_samp(values):
    m = sum(values) / len(values)
    return sum((v - m) ** 2 for v in values) / (len(values) - 1)


class MergeTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.dir.cleanup()

    def paths(self, runs, stem="op-latency-log"):
        out = []
        for j, txs in enumerate(runs):
            out.append(os.path.join(self.dir.name, f"{stem}-{j + 1}.csv"))
            write(out[-1], txs)
        return out

    def test_mean_and_variance(self):
        for seed, R, chunk in [(20, 3, 50_000_000), (21, 2, 50_000_000), (22, 3, 7)]:
            rng = random.Random(seed)
            runs = runs_of(random_txs(rng, 50), rng, R)
            paths = self.paths(runs)
            mean = os.path.join(self.dir.name, "want.csv")
            write_mean(mean, runs)
            with self.subTest(seed=seed, R=R, chunk=chunk):
                merged = os.path.join(self.dir.name, f"merged-{seed}.parquet")
                # Small chunks: blocks are merged a few at a time.
                orig = ob.merge.__defaults__
                ob.merge.__defaults__ = (chunk,)
                try:
                    got = ob.analyze(paths, merged=merged)
                finally:
                    ob.merge.__defaults__ = orig
                want = ob.analyze(mean)
                self.assertEqual(got[0]["runs"], R)
                for key in ["k", "txs", "time", "gas", "sumsq", *ob.TERMS]:
                    self.assertAlmostEqual(got[0][key], want[0][key], delta=1e-9 * abs(want[0][key]) + 1e-9, msg=key)
                # Terms near 0 differ by rounding, on the scale of ΣE².
                S = want[0]["sumsq"]
                pd.testing.assert_frame_equal(got[1].drop(columns="run_variance_ns2"), want[1], rtol=1e-9, atol=1e-12 * S)
                pd.testing.assert_frame_equal(got[2].drop(columns="t_var_ns2"), want[2], rtol=1e-9, atol=1e-6)
                # The lines keep the first run's order.
                first = pd.read_csv(paths[0])
                lines = read_parquet(merged)
                self.assertEqual(list(lines["row"]), list(first["row"]))
                self.assertEqual(list(lines["gas"]), list(first["gas"]))
                # Variances, from the definitions.
                row_var, tx_var = {}, []
                for txs in zip(*runs):
                    tx_var.append(var_samp([sum(sum(x) for x in t[2].values()) for t in txs]))
                    for row in txs[0][2]:
                        v = var_samp([sum(t[2][row]) for t in txs])
                        key = (row[0], 0 if row[0] in ob.NO_GAS_ROWS else row[1])
                        row_var[key] = row_var.get(key, 0.0) + v
                for r in got[1].itertuples():
                    self.assertAlmostEqual(r.run_variance_ns2, row_var[(r.name, r.gas)], delta=1e-9 * row_var[(r.name, r.gas)] + 1e-6)
                np.testing.assert_allclose(got[2]["t_var_ns2"], tx_var, rtol=1e-9, atol=1e-6)
                # The report prints the variance, and so does the averaged file given again.
                for res in [got, ob.analyze(merged)]:
                    out = io.StringIO()
                    ob.report(out, *res, top=3)
                    self.assertIn(f"run-to-run variance, over {R} runs", out.getvalue())
                head, by_name = ob.noise_tables(*got, top=50)
                self.assertAlmostEqual(head["tx_var"], sum(tx_var), delta=1e-9 * sum(tx_var))
                self.assertAlmostEqual(head["line_var"], sum(row_var.values()), delta=1e-9 * sum(tx_var))
                self.assertAlmostEqual(by_name["share"].sum(), 1.0, delta=1e-9)

    def test_default_path_and_reuse(self):
        rng = random.Random(23)
        paths = self.paths(runs_of(random_txs(rng, 20), rng, 3))
        ob.analyze(paths)
        merged = os.path.join(self.dir.name, "op-latency-log-mean.parquet")
        noise = os.path.join(self.dir.name, "op-latency-log-mean-txvar.parquet")
        self.assertTrue(os.path.exists(merged) and os.path.exists(noise))
        mtimes = [os.stat(f).st_mtime_ns for f in [merged, noise]]
        ob.analyze(paths)
        self.assertEqual([os.stat(f).st_mtime_ns for f in [merged, noise]], mtimes)
        # A changed run is merged again.
        rng2 = random.Random(24)
        write(paths[1], runs_of(random_txs(random.Random(23), 20), rng2, 1)[0])
        ob.analyze(paths)
        self.assertNotEqual(os.stat(merged).st_mtime_ns, mtimes[0])

    def test_mismatch(self):
        rng = random.Random(25)
        runs = runs_of(random_txs(rng, 20), rng, 3)
        b, i, samples = runs[1][5]
        row = next(iter(samples))
        for name, change in [
            ("other gas", lambda s: {**{r: x for r, x in s.items() if r != row}, (row[0], row[1] + 1): s[row]}),
            ("other count", lambda s: {**s, row: s[row] + [1.0]}),
            ("missing row", lambda s: {r: x for r, x in s.items() if r != row} or {("ADD", 3): [1.0]}),
        ]:
            with self.subTest(name):
                bad = [list(r) for r in runs]
                bad[1][5] = (b, i, change(samples))
                with self.assertRaisesRegex(ValueError, "the runs must record the same rows"):
                    ob.analyze(self.paths(bad, stem=name.replace(" ", "")))

    def test_cut_short(self):
        rng = random.Random(26)
        txs = random_txs(rng, 30)
        runs = runs_of(txs, rng, 3)
        paths = self.paths(runs)
        # Run 2 stops partway through a line: its last whole transaction goes too.
        with open(paths[1]) as f:
            lines = f.read().splitlines()
        with open(paths[1], "w") as f:
            f.write("\n".join(lines[:-3]) + "\n" + lines[-3][:4])
        block, index = map(int, lines[-4].split(",")[:2])
        keep = sum(1 for t in txs if (t[0], t[1]) < (block, index))
        totals, _, errs = ob.analyze(paths)
        self.assertEqual(totals["txs"], keep)
        self.assertLess((errs["block"].iloc[-1], errs["index"].iloc[-1]), (block, index))


if __name__ == "__main__":
    unittest.main()
