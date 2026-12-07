#!/usr/bin/env python3
"""SQL over lake tables: lakesql (nano-rdbms + LakeScan) vs DuckDB on the same Iceberg/Delta tables.

    python scripts/sql_check.py --lakesql ~/lc-build/lakesql --tables tables.json --out results/sql.md

Each query runs in lakesql with lake_prune on and off (5 times each, median wall time from --timing) and
once in DuckDB (iceberg_scan / delta_scan + the same local `cats` table); results must be identical.
"""
import argparse
import json
import re
import statistics
import subprocess

import duckdb

CATS = [("books", "media"), ("music", "media"), ("games", "toys"), ("tools", "hardware")]

QUERIES = [
    ("range count on clustered Iceberg table",
     "SELECT COUNT(*) FROM big WHERE id >= 1000000 AND id < 1010000"),
    ("same range on the shuffled copy",
     "SELECT COUNT(*) FROM shuf WHERE id >= 1000000 AND id < 1010000"),
    ("Iceberg x local table join + filters",
     "SELECT COUNT(*) FROM big b JOIN cats c ON b.category = c.name WHERE c.dept = 'toys' AND b.id < 200000"),
    ("Delta x local table join",
     "SELECT COUNT(*) FROM ev e JOIN cats c ON e.category = c.name WHERE c.dept = 'media'"),
    ("Iceberg x Delta join on id",
     "SELECT COUNT(*) FROM ice i JOIN ev e ON i.id = e.id WHERE i.user_id < 100"),
    ("Delta partition + stats pushdown, ordered rows",
     "SELECT id, user_id FROM ev WHERE category = 'music' AND id >= 3400 ORDER BY id"),
]


def lakesql(binary, setup, query, prune, reps):
    script = setup + f"SET lake_prune = {'on' if prune else 'off'};\n" + (query + ";\n") * reps
    p = subprocess.run([binary, "--timing", "--marks"], input=script, capture_output=True, text=True)
    if p.returncode:
        raise RuntimeError(p.stdout + p.stderr)
    # output blocks: rows, "#", "-- ms"
    blocks, cur, times = [], [], []
    for line in p.stdout.splitlines():
        if line == "#":
            blocks.append(cur)
            cur = []
        elif line.startswith("-- ") and line.endswith(" ms"):
            times.append(float(line[3:-3]))
        elif not line.startswith(("CREATE", "INSERT", "SET")):
            cur.append(line)
    return blocks[-1], statistics.median(times[-reps:])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lakesql", required=True)
    ap.add_argument("--tables", required=True)
    ap.add_argument("--wh", default="/home/chiku/lc-wh")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--out")
    a = ap.parse_args()
    info = json.load(open(a.tables))
    big, shuf, ice = info["iceberg"]["clustered"]["metadata"], info["iceberg"]["shuffled"]["metadata"], info["iceberg"]["events"]["metadata"]
    ev = info["delta"]["events"]["path"]
    setup = (f"CREATE EXTERNAL TABLE big USING ICEBERG LOCATION '{big}';\n"
             f"CREATE EXTERNAL TABLE shuf USING ICEBERG LOCATION '{shuf}';\n"
             f"CREATE EXTERNAL TABLE ice USING ICEBERG LOCATION '{ice}';\n"
             f"CREATE EXTERNAL TABLE ev USING DELTA LOCATION '{ev}';\n"
             "CREATE TABLE cats (name TEXT, dept TEXT);\n"
             "INSERT INTO cats VALUES " + ", ".join(f"('{n}', '{d}')" for n, d in CATS) + ";\n")
    con = duckdb.connect()
    con.execute("LOAD iceberg; LOAD delta;")
    con.execute(f"CREATE VIEW big AS SELECT * FROM iceberg_scan('{big}')")
    con.execute(f"CREATE VIEW shuf AS SELECT * FROM iceberg_scan('{shuf}')")
    con.execute(f"CREATE VIEW ice AS SELECT * FROM iceberg_scan('{ice}')")
    con.execute(f"CREATE VIEW ev AS SELECT * FROM delta_scan('{ev}')")
    con.execute("CREATE TABLE cats (name TEXT, dept TEXT)")
    con.executemany("INSERT INTO cats VALUES (?, ?)", CATS)

    explain = subprocess.run([a.lakesql], input=setup + "".join(f"EXPLAIN {q};\n" for _, q in QUERIES),
                             capture_output=True, text=True).stdout
    rows, ok_all = [], True
    for label, q in QUERIES:
        on, t_on = lakesql(a.lakesql, setup, q, True, a.reps)
        off, t_off = lakesql(a.lakesql, setup, q, False, a.reps)
        duck = ["|".join(str(v) for v in r) for r in con.execute(q).fetchall()]
        ok = on == off == duck
        ok_all &= ok
        rows.append(f"| {label} | {len(on)} | {on[0] if len(on) == 1 else '(' + str(len(on)) + ' rows)'} | "
                    f"{t_on:.1f} | {t_off:.1f} | {t_off / t_on:.1f}× | {'yes' if ok else '**NO**'} |")
        print(rows[-1], flush=True)
    md = ["| query | rows | result | ms (pruning on) | ms (pruning off) | speed-up | same as DuckDB |",
          "|---|---:|---|---:|---:|---:|---|"] + rows
    md.append(f"\nlakesql wall time per statement (median of {a.reps}, in one process, warm cache).\n\nEXPLAIN output:\n\n```\n"
              + "\n".join(l for l in explain.splitlines() if not l.startswith(("CREATE", "INSERT"))) + "\n```")
    text = "\n".join(md)
    print(text)
    if a.out:
        open(a.out, "w").write(text + "\n")
    raise SystemExit(0 if ok_all else 1)


if __name__ == "__main__":
    main()
