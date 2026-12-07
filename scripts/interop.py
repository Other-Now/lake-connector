#!/usr/bin/env python3
"""Row-for-row interop check: lakecat vs the reference readers.

    python scripts/interop.py --lakecat ~/lc-build/lakecat --tables tables.json --out results/interop.md

For every case the three readers' outputs are canonicalised (ints, %.17g doubles, timestamps as epoch
microseconds, dates as epoch days, NULL as \\N), sorted, and compared as multisets. A case passes only if
lakecat matches the format's own library (PyIceberg / delta-rs) AND DuckDB's extension, when it ran.
"""
import argparse
import json
import os
import subprocess
import sys

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan


def canon_arrow(t: pa.Table, cols):
    t = t.select(cols)
    out_cols = []
    for c in cols:
        a = t.column(c)
        if pa.types.is_timestamp(a.type):
            a = a.cast(pa.timestamp("us")).cast(pa.int64())
        elif pa.types.is_date32(a.type):
            a = a.cast(pa.int32())
        out_cols.append(a.to_pylist())
    rows = []
    for r in zip(*out_cols):
        rows.append(tuple("\\N" if v is None else format(v, ".17g") if isinstance(v, float) else str(v) for v in r))
    return sorted(rows)


def lakecat(binary, args):
    p = subprocess.run([binary] + args, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(p.stderr)
    lines = p.stdout.rstrip("\n").split("\n")
    cols = lines[0].split("\t")
    plan = json.loads([l for l in p.stderr.splitlines() if l.startswith("PLAN ")][-1][5:])
    return cols, sorted(tuple(l.split("\t")) for l in lines[1:] if l), plan


def metadata_with_current(meta_path, snapshot_id):
    d = os.path.dirname(meta_path)
    for f in sorted(os.listdir(d)):
        if f.endswith(".metadata.json"):
            if json.load(open(os.path.join(d, f))).get("current-snapshot-id") == snapshot_id:
                return os.path.join(d, f)
    raise RuntimeError("no metadata file with current snapshot %d" % snapshot_id)


def describe(con, src):
    return {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()}


def duck_select(con, src, cols, types, where=""):
    exprs = []
    for c in cols:
        t = types[c]
        exprs.append(f"epoch_us({c})" if t.startswith("TIMESTAMP") else
                     f"datediff('day', DATE '1970-01-01', {c})" if t == "DATE" else c)
    w = f" WHERE {where}" if where else ""
    q = f"SELECT {', '.join(exprs)} FROM {src}{w}"
    t = con.execute(q).fetch_arrow_table()
    return canon_arrow(t.rename_columns(cols), cols)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lakecat", required=True)
    ap.add_argument("--tables", required=True)
    ap.add_argument("--catalog", default="http://localhost:8181")
    ap.add_argument("--out")
    ap.add_argument("--only", default="")
    a = ap.parse_args()
    info = json.load(open(a.tables))
    cat = RestCatalog("rest", uri=a.catalog)
    con = duckdb.connect()
    duck_ok = True
    try:
        con.execute("INSTALL iceberg; LOAD iceberg; INSTALL delta; LOAD delta;")
    except Exception as e:  # offline: DuckDB column shows "n/a"
        print("duckdb extensions unavailable:", e, file=sys.stderr)
        duck_ok = False

    results = []

    def record(name, ours, ref, ref_name, duck=None, plan=None):
        ok = ours == ref and (duck is None or duck == ours)
        results.append(dict(case=name, rows=len(ours), ref=ref_name, ref_rows=len(ref),
                            duck_rows=None if duck is None else len(duck), match=ok,
                            files=None if plan is None else f"{plan['files_scanned']}/{plan['files_total']}"))
        print(("OK  " if ok else "BAD ") + name, len(ours), len(ref), "-" if duck is None else len(duck), flush=True)

    def duck_try(fn):
        if not duck_ok:
            return None
        try:
            return fn()
        except Exception as e:
            print("  duckdb failed:", str(e).splitlines()[0], file=sys.stderr)
            return None

    # ---- Iceberg ----
    if "iceberg" in a.only or not a.only:
        ev = info["iceberg"]["events"]
        tbl = cat.load_table("lc.events")
        meta = tbl.metadata_location
        for i, s in enumerate(ev["snapshots"]):
            cols, ours, plan = lakecat(a.lakecat, ["iceberg", meta, "--snapshot", str(s["snapshot_id"])])
            ref = canon_arrow(tbl.scan(snapshot_id=s["snapshot_id"]).to_arrow(), cols)
            # DuckDB 1.1 has no snapshot argument: give it the metadata file in which this snapshot was current
            old = metadata_with_current(meta, s["snapshot_id"])
            duck = duck_try(lambda: duck_select(con, f"iceberg_scan('{old}')", cols, describe(con, f"iceberg_scan('{old}')")))
            record(f"iceberg events snapshot {i + 1} (--snapshot)", ours, ref, "PyIceberg", duck, plan)
            _, ours2, _ = lakecat(a.lakecat, ["iceberg", meta, "--as-of", str(s["timestamp_ms"])])
            record(f"iceberg events snapshot {i + 1} (--as-of timestamp)", ours2, ref, "PyIceberg")
        _, ours, plan = lakecat(a.lakecat, ["iceberg", "rest:" + a.catalog + "/lc.events"])
        record("iceberg events current (via REST loadTable)", ours, canon_arrow(tbl.scan().to_arrow(), cols), "PyIceberg", None, plan)

        for name in ("clustered", "shuffled"):
            t = cat.load_table(f"lc.{name}")
            m = t.metadata_location
            lo, hi = 1_000_000, 1_010_000
            cols, ours, plan = lakecat(a.lakecat, ["iceberg", m, "--where", f"id >= {lo} and id < {hi}"])
            ref = canon_arrow(t.scan(row_filter=And(GreaterThanOrEqual("id", lo), LessThan("id", hi))).to_arrow(), cols)
            duck = duck_try(lambda: duck_select(con, f"iceberg_scan('{m}')", cols,
                                                describe(con, f"iceberg_scan('{m}')"),
                                                f"id >= {lo} AND id < {hi}"))
            record(f"iceberg {name} WHERE id in [1.00M, 1.01M)", ours, ref, "PyIceberg", duck, plan)

    # ---- Iceberg written by lakecat (mixed with PyIceberg appends) ----
    if "write" in a.only or not a.only:
        from make_tables import EVENTS_SCHEMA, events_batch
        try:
            cat.drop_table("lc.written")
        except Exception:
            pass
        cat.create_table("lc.written", schema=EVENTS_SCHEMA)
        steps = [("lakecat", 0), ("lakecat", 1000), ("pyiceberg", 2000), ("lakecat", 3000)]
        for who, start in steps:
            if who == "lakecat":
                subprocess.run([a.lakecat, "append", "--catalog", a.catalog, "--table", "lc.written",
                                "--rows", "1000", "--start", str(start), "--tag", "lc"], check=True, capture_output=True)
            else:
                cat.load_table("lc.written").append(events_batch(start, 1000, seed=9))
        t = cat.load_table("lc.written")
        m = t.metadata_location
        for i, s in enumerate(t.metadata.snapshots):
            cols, ours, plan = lakecat(a.lakecat, ["iceberg", m, "--snapshot", str(s.snapshot_id)])
            ref = canon_arrow(t.scan(snapshot_id=s.snapshot_id).to_arrow(), cols)
            duck = None
            if i == len(t.metadata.snapshots) - 1:
                duck = duck_try(lambda: duck_select(con, f"iceberg_scan('{m}')", cols, describe(con, f"iceberg_scan('{m}')")))
            record(f"iceberg written: after {steps[i][0]} append #{i + 1}", ours, ref, "PyIceberg", duck, plan)

    # ---- Delta ----
    if "delta" in a.only or not a.only:
        ev = info["delta"]["events"]["path"]
        dtab = DeltaTable(ev)
        for v in range(dtab.version() + 1):
            for ck in ([], ["--no-checkpoint"]):
                cols, ours, plan = lakecat(a.lakecat, ["delta", ev, "--version", str(v)] + ck)
                ref = canon_arrow(DeltaTable(ev, version=v).to_pyarrow_table(), cols)
                duck = None
                if v == dtab.version() and not ck:
                    duck = duck_try(lambda: duck_select(con, f"delta_scan('{ev}')", cols,
                                                        describe(con, f"delta_scan('{ev}')")))
                record(f"delta events version {v}{' (JSON replay only)' if ck else ''}", ours, ref, "delta-rs", duck, plan)
        cols, ours, plan = lakecat(a.lakecat, ["delta", ev, "--where", "category = 'music' and id >= 1500"])
        ref = canon_arrow(dtab.to_pyarrow_table(filters=[("category", "=", "music"), ("id", ">=", 1500)]), cols)
        record("delta events WHERE category='music' AND id>=1500", ours, ref, "delta-rs", None, plan)
        lg = info["delta"]["log1000"]["path"]
        cols, ours, plan = lakecat(a.lakecat, ["delta", lg])
        duck = duck_try(lambda: duck_select(con, f"delta_scan('{lg}')", cols,
                                            describe(con, f"delta_scan('{lg}')")))
        record("delta log1000 (1000 commits, checkpoints)", ours, canon_arrow(DeltaTable(lg).to_pyarrow_table(), cols), "delta-rs", duck, plan)

    bad = [r for r in results if not r["match"]]
    md = ["| case | rows (lakecat) | reference | ref rows | DuckDB rows | files scanned | match |", "|---|---:|---|---:|---:|---:|---|"]
    for r in results:
        md.append(f"| {r['case']} | {r['rows']} | {r['ref']} | {r['ref_rows']} | "
                  f"{'n/a' if r['duck_rows'] is None else r['duck_rows']} | {r['files'] or ''} | {'yes' if r['match'] else '**NO**'} |")
    md.append(f"\n{len(results) - len(bad)}/{len(results)} cases identical (multiset of canonicalised rows).")
    text = "\n".join(md)
    print(text)
    if a.out:
        open(a.out, "w").write(text + "\n")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
