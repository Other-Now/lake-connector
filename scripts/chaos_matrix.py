#!/usr/bin/env python3
"""Runs commit_chaos.py over the configurations reported in results/commits.md.

    python scripts/chaos_matrix.py --lakecat ~/lc-build/lakecat --trials 3 --out results/commits.md
"""
import argparse
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))

CONFIGS = [
    # label, args, trials-multiplier (scaling rows run once)
    ("1 writer", ["--writers", "1", "--commits", "60"], 0),
    ("2 writers", ["--writers", "2", "--commits", "40"], 0),
    ("4 writers", ["--writers", "4", "--commits", "40"], 0),
    ("8 writers", ["--writers", "8", "--commits", "20"], 0),
    ("4 writers, stale rebase (control)", ["--writers", "4", "--commits", "40", "--stale-rebase"], 1),
    ("4 writers, kill -9 every ~150 ms, no retry", ["--writers", "4", "--commits", "40", "--kill-ms", "150"], 1),
    ("4 writers, kill -9 + retry with commit-id token", ["--writers", "4", "--commits", "40", "--kill-ms", "150", "--retry-killed"], 1),
    ("4 writers, kill -9 + retry without token (control)", ["--writers", "4", "--commits", "40", "--kill-ms", "150", "--retry-killed", "--no-token"], 1),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lakecat", required=True)
    ap.add_argument("--catalog", default="http://localhost:8181")
    ap.add_argument("--trials", type=int, default=3)
    ap.add_argument("--out")
    a = ap.parse_args()
    rows = []
    for label, args, mult in CONFIGS:
        for trial in range(max(1, a.trials * mult)):
            p = subprocess.run([sys.executable, os.path.join(HERE, "commit_chaos.py"), "--lakecat", a.lakecat,
                                "--catalog", a.catalog, "--label", label] + args, capture_output=True, text=True)
            line = [l for l in p.stdout.splitlines() if l.startswith("CHAOS ")]
            if not line:
                print(p.stdout, p.stderr, file=sys.stderr)
                raise SystemExit(f"run failed: {label}")
            r = json.loads(line[0][6:])
            rows.append(r)
            print(line[0], flush=True)
    md = ["| configuration | attempted | acked | killed | lost acked commits | duplicated commits | committed but unacked | "
          "commits/s | attempts mean / max | commit p50 / p99 ms |",
          "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for r in rows:
        md.append(f"| {r['label']} | {r['attempted']} | {r['acked']} | {r['killed']} | {r['lost_acked_commits']} | "
                  f"{r['duplicated_commits']} | {r['committed_unacked']} | {r['commits_per_s']} | "
                  f"{r['attempts_mean']} / {r['attempts_max']} | {r['commit_ms_p50']} / {r['commit_ms_p99']} |")
    md.append("\nEach commit = one `lakecat append` process (100 rows, one data file) against the Iceberg REST catalog "
              "(JDBC/SQLite) on the same 4-vCPU WSL2 VM. Audit with PyIceberg. 'committed but unacked' = the catalog "
              "applied it but the writer was killed before printing ACK.")
    text = "\n".join(md)
    print(text)
    if a.out:
        open(a.out, "w").write(text + "\n")
        open(a.out.replace(".md", ".jsonl"), "w").write("".join(json.dumps(r) + "\n" for r in rows))


if __name__ == "__main__":
    main()
