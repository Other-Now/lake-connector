#!/usr/bin/env python3
"""Concurrent Iceberg appends through the REST catalog, optionally with kill -9s, then an audit.

    python scripts/commit_chaos.py --lakecat ~/lc-build/lakecat --writers 4 --commits 40 [--kill-ms 300] [--stale-rebase]

Each writer process loops `lakecat append` with a disjoint id range per commit (writer w, commit k ->
ids [w*1e9 + k*R, ... + R)). An append prints ACK only after the catalog accepted it. A killer (optional)
SIGKILLs a random in-flight append every --kill-ms, so some die while writing files, some mid-POST,
some after the commit but before the ACK.

Audit (with PyIceberg, an independent reader):
  lost     = acked commits whose rows are not all in the final table      (must be 0)
  dup      = ids present more than once                                    (must be 0)
  unacked  = commits present in the table that were never acked (killed after the catalog applied them)
Also reports throughput, commit latency and how many attempts (409 retries) commits needed.
"""
import argparse
import json
import random
import statistics
import subprocess
import sys
import threading
import time
from collections import Counter

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lakecat", required=True)
    ap.add_argument("--catalog", default="http://localhost:8181")
    ap.add_argument("--table", default="lc.chaos")
    ap.add_argument("--writers", type=int, default=4)
    ap.add_argument("--commits", type=int, default=40, help="attempted commits per writer")
    ap.add_argument("--rows", type=int, default=100)
    ap.add_argument("--kill-ms", type=int, default=0)
    ap.add_argument("--stale-rebase", action="store_true")
    ap.add_argument("--retry-killed", action="store_true", help="re-run a killed append until it is acked")
    ap.add_argument("--no-token", action="store_true", help="retry without the idempotency token (control)")
    ap.add_argument("--label", default="")
    a = ap.parse_args()

    cat = RestCatalog("rest", uri=a.catalog)
    try:
        cat.drop_table(a.table)
    except Exception:
        pass
    cat.create_table(a.table, schema=Schema(NestedField(1, "id", LongType(), required=False),
                                            NestedField(2, "tag", StringType(), required=False)))

    lock = threading.Lock()
    acked, killed, failed, live = [], [], [], {}
    stop = threading.Event()

    def writer(w):
        k = 0
        retry = False
        while k < a.commits:
            start = w * 1_000_000_000 + k * a.rows
            cmd = [a.lakecat, "append", "--catalog", a.catalog, "--table", a.table, "--rows", str(a.rows),
                   "--start", str(start), "--tag", f"w{w}"] + (["--stale-rebase"] if a.stale_rebase else [])
            if not a.no_token:
                cmd += ["--commit-id", f"w{w}-c{k}"]
            k += 1
            t0 = time.time()
            p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            with lock:
                live[p.pid] = p
            out, err = p.communicate()
            with lock:
                live.pop(p.pid, None)
            ack = [l for l in out.splitlines() if l.startswith("ACK ")]
            if ack:
                kv = dict(x.split("=") for x in ack[0].split()[1:])
                with lock:
                    acked.append(dict(start=start, attempts=int(kv["attempts"]), ms=float(kv["ms"]), wall=time.time() - t0,
                                      already=kv.get("already") == "1", retry=retry))
                retry = False
            elif p.returncode == -9:
                with lock:
                    killed.append(start)
                if a.retry_killed:
                    k -= 1          # same commit again (same ids, same token)
                    retry = True
            else:
                with lock:
                    failed.append((start, err.strip()[-300:]))

    def killer():
        rng = random.Random(1)
        while not stop.is_set():
            time.sleep(a.kill_ms / 1000 * rng.uniform(0.5, 1.5))
            with lock:
                procs = list(live.values())
            if procs:
                try:
                    rng.choice(procs).kill()
                except Exception:
                    pass

    t0 = time.time()
    ths = [threading.Thread(target=writer, args=(w,)) for w in range(a.writers)]
    kt = threading.Thread(target=killer, daemon=True) if a.kill_ms else None
    for t in ths:
        t.start()
    if kt:
        kt.start()
    for t in ths:
        t.join()
    stop.set()
    elapsed = time.time() - t0

    # ---- audit ----
    t = cat.load_table(a.table)
    ids = t.scan(selected_fields=("id",)).to_arrow().column("id").to_pylist()
    c = Counter(ids)
    dup = sum(1 for v in c.values() if v > 1)
    present = set(c)
    lost = sorted({x["start"] for x in acked if not all(i in present for i in range(x["start"], x["start"] + a.rows))})
    acked_starts = {x["start"] for x in acked}
    starts_in_table = {i - (i % 1_000_000_000) % a.rows for i in present}
    unacked = sorted(starts_in_table - acked_starts)
    dup_commits = len({i - (i % 1_000_000_000) % a.rows for i, n in c.items() if n > 1})
    snaps = len(t.metadata.snapshots)
    att = [x["attempts"] for x in acked if not x["already"]]
    already = sum(1 for x in acked if x["already"])
    acked_unique = {x["start"] for x in acked}
    lat = sorted(x["wall"] * 1000 for x in acked if not x["already"])
    res = dict(label=a.label, mode="stale-rebase" if a.stale_rebase else "correct", writers=a.writers,
               kill_ms=a.kill_ms, retry_killed=a.retry_killed, token=not a.no_token,
               attempted=a.writers * a.commits, acked=len(acked_unique), retries_found_already_committed=already, killed=len(killed),
               failed=len(failed), lost_acked_commits=len(lost), duplicate_ids=dup, duplicated_commits=dup_commits, committed_unacked=len(unacked),
               rows_in_table=len(ids), snapshots=snaps, elapsed_s=round(elapsed, 2),
               commits_per_s=round(len(acked) / elapsed, 1),
               attempts_mean=round(statistics.mean(att), 2) if att else None, attempts_max=max(att) if att else None,
               commit_ms_p50=round(lat[len(lat) // 2], 1) if lat else None,
               commit_ms_p99=round(lat[min(len(lat) - 1, int(len(lat) * 0.99))], 1) if lat else None)
    print("CHAOS " + json.dumps(res), flush=True)
    for f in failed[:3]:
        print("  failed:", f, file=sys.stderr)


if __name__ == "__main__":
    main()
