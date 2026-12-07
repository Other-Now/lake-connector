#!/usr/bin/env python3
"""Delta log replay cost with and without checkpoints.

    python scripts/bench_delta.py --lakecat ~/lc-build/lakecat --table ~/lc-delta/log1000 --out results/delta_replay.md

The table has 1000 single-file append commits; delta-rs writes a checkpoint every 100 commits (at
versions 99, 199, ...). Loading version V either reads the newest checkpoint <= V plus the JSON commits
after it, or (--no-checkpoint) replays every JSON commit from 0.

lakecat --repeat N plans the same version N times in one process: "cold" is the first plan (it pays
Arrow's one-time initialisation, ~4-5 ms here), "warm" the median of the others. delta-rs's own load
time (DeltaTable(path, version=V) + files()) is the reference.
"""
import argparse
import json
import statistics
import subprocess
import time

from deltalake import DeltaTable


def plan(lakecat, table, v, mode, repeat):
    extra = {"checkpoint": [], "checkpoint-all-cols": ["--ckpt-all-columns"], "json": ["--no-checkpoint"]}[mode]
    p = subprocess.run([lakecat, "delta", table, "--version", str(v), "--out", "files", "--repeat", str(repeat)] + extra,
                       capture_output=True, text=True, check=True)
    rep = json.loads([l for l in p.stderr.splitlines() if l.startswith("REPEAT ")][-1][7:])
    pl = json.loads([l for l in p.stderr.splitlines() if l.startswith("PLAN ")][-1][5:])
    return dict(cold=rep["cold_ms"], warm=rep["warm_median_ms"], logs=pl["log_or_manifest_files_read"], live=pl["files_total"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lakecat", required=True)
    ap.add_argument("--table", required=True)
    ap.add_argument("--repeat", type=int, default=21)
    ap.add_argument("--versions", default="50,99,100,150,199,500,950,999")
    ap.add_argument("--out")
    a = ap.parse_args()
    rows, js = [], []
    for v in map(int, a.versions.split(",")):
        r = {m: plan(a.lakecat, a.table, v, m, a.repeat) for m in ("checkpoint", "checkpoint-all-cols", "json")}
        assert r["checkpoint"]["live"] == r["json"]["live"] == v + 1
        ref = []
        for _ in range(7):
            t0 = time.perf_counter()
            DeltaTable(a.table, version=v).files()
            ref.append((time.perf_counter() - t0) * 1000)
        c, j = r["checkpoint"], r["json"]
        rows.append(f"| {v} | {c['live']} | {c['logs']} | {c['warm']:.2f} | {r['checkpoint-all-cols']['warm']:.2f} | {c['cold']:.2f} | "
                    f"{j['logs']} | {j['warm']:.2f} | {j['cold']:.2f} | {j['warm'] / c['warm']:.1f}× | {statistics.median(ref):.2f} |")
        js.append(dict(version=v, **r, delta_rs_ms=statistics.median(ref)))
        print(rows[-1], flush=True)
    md = ["| version | live files | log files read (ckpt) | warm ms (ckpt) | warm ms (ckpt, all columns) | cold ms (ckpt) | "
          "log files read (JSON only) | warm ms (JSON only) | cold ms (JSON only) | warm speed-up | delta-rs ms |",
          "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"] + rows
    md.append(f"\nlakecat plan time = list _delta_log + read checkpoint/commits + build the file list (incl. parsing each "
              f"file's stats JSON). Warm = median of {a.repeat - 1} in-process repeats after the first; cold = first. "
              "Local filesystem, warm page cache. A checkpoint file counts as one log file read.")
    text = "\n".join(md)
    print(text)
    if a.out:
        open(a.out, "w").write(text + "\n")
        open(a.out.replace(".md", ".json"), "w").write(json.dumps(js, indent=1) + "\n")


if __name__ == "__main__":
    main()
