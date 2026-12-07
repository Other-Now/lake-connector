#!/usr/bin/env python3
"""Pruning benchmark: files skipped by manifest min/max, and the scan speed-up.

    python scripts/bench_prune.py --lakecat ~/lc-build/lakecat --wh ~/lc-wh --reps 5 --out results/pruning.md

Same 2M rows written by PyIceberg twice: `clustered` (sorted by id) and `shuffled` (random order).
For each range predicate on id, lakecat counts the matching rows with pruning on and off.
Times: plan = metadata + manifest list + manifest reads and pruning; read = Parquet decode + row filter.
"""
import argparse
import json
import statistics
import subprocess


def run(lakecat, table, where, prune):
    args = [lakecat, "iceberg", table, "--out", "count", "--where", where] + ([] if prune else ["--no-prune"])
    p = subprocess.run(args, capture_output=True, text=True, check=True)
    plan = json.loads([l for l in p.stderr.splitlines() if l.startswith("PLAN ")][-1][5:])
    return int(p.stdout.strip()), plan


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lakecat", required=True)
    ap.add_argument("--wh", required=True)
    ap.add_argument("--rows", type=int, default=2_000_000)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--out")
    a = ap.parse_args()
    n = a.rows
    cases = [("point id = n/2", f"id = {n // 2}"),
             ("0.5% range", f"id >= {n // 2} and id < {n // 2 + n // 200}"),
             ("5% range", f"id >= {n // 2} and id < {n // 2 + n // 20}"),
             ("50% range", f"id >= {n // 4} and id < {3 * n // 4}"),
             ("non-key column (user_id = 7)", "user_id = 7")]
    rows, js = [], []
    for table in ("clustered", "shuffled"):
        for label, where in cases:
            res = {}
            for prune in (True, False):
                plans, cnt = [], None
                for _ in range(a.reps):
                    cnt, p = run(a.lakecat, f"{a.wh}/lc/{table}", where, prune)
                    plans.append(p)
                res[prune] = dict(count=cnt, files=plans[0]["files_scanned"], total=plans[0]["files_total"],
                                  plan_ms=statistics.median(p["plan_ms"] for p in plans),
                                  read_ms=statistics.median(p["read_ms"] for p in plans),
                                  ms=statistics.median(p["plan_ms"] + p["read_ms"] for p in plans))
            on, off = res[True], res[False]
            assert on["count"] == off["count"], (table, where)
            skipped = 100 * (on["total"] - on["files"]) / on["total"]
            rows.append(f"| {table} | {label} | {on['count']} | {on['files']}/{on['total']} | {skipped:.0f}% | "
                        f"{on['plan_ms']:.1f} | {on['ms']:.1f} | {off['ms']:.1f} | {off['ms'] / on['ms']:.1f}× |")
            js.append(dict(table=table, case=label, where=where, on=on, off=off))
            print(rows[-1], flush=True)
    md = ["| table | predicate | rows | files read | skipped | plan ms | total ms (pruned) | total ms (no pruning) | speed-up |",
          "|---|---|---:|---:|---:|---:|---:|---:|---:|"] + rows
    md.append(f"\nlakecat `--out count`, median of {a.reps} runs, warm page cache, local filesystem. "
              "Same rows in both tables; only the physical order differs.")
    text = "\n".join(md)
    print(text)
    if a.out:
        open(a.out, "w").write(text + "\n")
        open(a.out.replace(".md", ".json"), "w").write(json.dumps(js, indent=1) + "\n")


if __name__ == "__main__":
    main()
