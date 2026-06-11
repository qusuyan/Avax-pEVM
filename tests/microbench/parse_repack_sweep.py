#!/usr/bin/env python3
"""Parse `go test -bench BenchmarkRepackEndToEndMicrobench` output into a CSV.

Each benchmark line looks like:
  BenchmarkRepackEndToEndMicrobench/zipf_0.00/seqfill/serial-16   1   1.1e9 ns/op   167.4 MgasPerSecExec  ... 36798384 B/op  449319 allocs/op

The sub-benchmark name encodes the identity columns
(zipf / packing / executor / workers); every "<value> <metric>" pair after
ns/op (plus ns/op, B/op, allocs/op) becomes a metric column. Identity columns
come first; metric columns follow in first-seen order so the header is stable.

Usage: parse_repack_sweep.py <raw.txt> <out.csv>
"""
import csv
import re
import sys

LINE = re.compile(r"^BenchmarkRepackEndToEndMicrobench/(\S+?)-(\d+)\s+\d+\s+(.*)$")
# Identity from the slash path: zipf_{z}/{packing}/{executor}[/w{w}]
PATH = re.compile(r"^zipf_([0-9.]+)/([^/]+)/([^/]+)(?:/w(\d+))?$")
# A metric token is "<number> <name>"; numbers may be sci-notation / floats / ints.
PAIR = re.compile(r"([+-]?[0-9.]+(?:e[+-]?[0-9]+)?)\s+([A-Za-z/]+)")


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    raw_path, csv_path = sys.argv[1], sys.argv[2]

    rows = []
    metric_order = []
    metric_seen = set()
    with open(raw_path) as fh:
        for line in fh:
            m = LINE.match(line.strip())
            if not m:
                continue
            path, gomaxprocs, rest = m.group(1), m.group(2), m.group(3)
            p = PATH.match(path)
            if not p:
                print(f"WARN: unparsed name: {path}", file=sys.stderr)
                continue
            zipf, packing, executor, workers = p.groups()
            row = {
                "zipf": zipf,
                "packing": packing,
                "executor": executor,
                # serial has no /w suffix; it is single-threaded.
                "workers": workers if workers is not None else "1",
            }
            for val, name in PAIR.findall(rest):
                if name not in metric_seen:
                    metric_seen.add(name)
                    metric_order.append(name)
                row[name] = val
            rows.append(row)

    if not rows:
        sys.exit("no benchmark lines found")

    header = ["zipf", "packing", "executor", "workers"] + metric_order
    with open(csv_path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=header)
        w.writeheader()
        for row in rows:
            w.writerow(row)
    print(f"wrote {len(rows)} rows x {len(header)} cols -> {csv_path}")


if __name__ == "__main__":
    main()
