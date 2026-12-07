#!/usr/bin/env python3
"""Creates the test tables with the reference writers (PyIceberg through the REST catalog, delta-rs).

    python scripts/make_tables.py --catalog http://localhost:8181 --delta-root ~/lc-delta [--big-rows 2000000]

Iceberg (namespace lc):
  events     6 columns incl. date/timestamp/nulls, 3 appends -> 3 snapshots (time travel)
  clustered  big table written sorted by id, small target file size -> many files with narrow id ranges
  shuffled   the same rows in random order -> every file spans almost the whole id range (pruning control)
  commits    empty table for the concurrent-writer test (id long, tag string)
Delta (under --delta-root):
  events     same 3 batches, partitioned by category, then a DELETE (writes remove actions) and a checkpoint
  log1000    1000 small appends: replay cost with vs without checkpoints
Writes tables.json with snapshot ids / timestamps for the interop checks.
"""
import argparse
import datetime as dt
import json
import os
import time

import numpy as np
import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (DateType, DoubleType, LongType, NestedField, StringType, TimestampType)


def events_batch(start, n, seed):
    rng = np.random.default_rng(seed)
    ids = np.arange(start, start + n, dtype=np.int64)
    amount = rng.random(n) * 100
    amount_mask = rng.random(n) < 0.05          # 5% NULL amounts
    cats = np.array(["books", "games", "music", "tools"])[rng.integers(0, 4, n)]
    return pa.table({
        "id": pa.array(ids, pa.int64()),
        "ts": pa.array((1_700_000_000_000_000 + ids * 1_000_000).astype("datetime64[us]"), pa.timestamp("us")),
        "user_id": pa.array(rng.integers(0, 500, n), pa.int64()),
        "category": pa.array(cats, pa.string()),
        "amount": pa.array(np.where(amount_mask, np.nan, amount), pa.float64(), mask=amount_mask),
        "day": pa.array([dt.date(2024, 1, 1) + dt.timedelta(days=int(i % 90)) for i in ids], pa.date32()),
    })


EVENTS_SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=False),
    NestedField(2, "ts", TimestampType(), required=False),
    NestedField(3, "user_id", LongType(), required=False),
    NestedField(4, "category", StringType(), required=False),
    NestedField(5, "amount", DoubleType(), required=False),
    NestedField(6, "day", DateType(), required=False),
)


def big_table(n, seed=7):
    rng = np.random.default_rng(seed)
    ids = np.arange(n, dtype=np.int64)
    return pa.table({
        "id": ids,
        "user_id": rng.integers(0, 100_000, n),
        "category": pa.array(np.array(["books", "games", "music", "tools"])[rng.integers(0, 4, n)]),
        "amount": rng.random(n) * 100,
    })


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--catalog", default="http://localhost:8181")
    ap.add_argument("--delta-root", required=True)
    ap.add_argument("--big-rows", type=int, default=2_000_000)
    ap.add_argument("--log-commits", type=int, default=1000)
    ap.add_argument("--out", default="tables.json")
    a = ap.parse_args()

    cat = RestCatalog("rest", uri=a.catalog)
    try:
        cat.create_namespace("lc")
    except Exception:
        pass
    info = {"iceberg": {}, "delta": {}}

    # events: three appends = three snapshots
    t = cat.create_table("lc.events", schema=EVENTS_SCHEMA)
    snaps = []
    for i in range(3):
        t.append(events_batch(i * 1000, 1000, seed=i))
        t = cat.load_table("lc.events")
        s = t.current_snapshot()
        snaps.append({"snapshot_id": s.snapshot_id, "timestamp_ms": s.timestamp_ms})
        time.sleep(0.05)
    info["iceberg"]["events"] = {"metadata": t.metadata_location, "snapshots": snaps}

    # clustered vs shuffled: same rows, ~1 MiB target files
    big = big_table(a.big_rows)
    props = {"write.target-file-size-bytes": str(1 << 20)}
    for name, tbl in (("clustered", big), ("shuffled", big.take(np.random.default_rng(1).permutation(big.num_rows)))):
        it = cat.create_table(f"lc.{name}", schema=big.schema, properties=props)
        it.append(tbl)
        it = cat.load_table(f"lc.{name}")
        info["iceberg"][name] = {"metadata": it.metadata_location, "files": len(it.inspect.files())}

    cat.create_table("lc.commits", schema=Schema(NestedField(1, "id", LongType(), required=False),
                                                 NestedField(2, "tag", StringType(), required=False)))

    # Delta
    from deltalake import DeltaTable, write_deltalake
    root = os.path.expanduser(a.delta_root)
    ev = os.path.join(root, "events")
    for i in range(3):
        write_deltalake(ev, events_batch(i * 1000, 1000, seed=i), mode="append", partition_by=["category"])
    d = DeltaTable(ev)
    d.delete("user_id < 50")   # rewrites files -> remove + add actions
    d = DeltaTable(ev)
    d.create_checkpoint()
    write_deltalake(ev, events_batch(3000, 500, seed=3), mode="append", partition_by=["category"])
    info["delta"]["events"] = {"path": ev, "version": DeltaTable(ev).version()}

    lg = os.path.join(root, "log1000")
    t0 = time.time()
    for i in range(a.log_commits):
        write_deltalake(lg, pa.table({"id": pa.array(np.arange(i * 10, i * 10 + 10), pa.int64()),
                                      "tag": pa.array([f"c{i}"] * 10)}), mode="append")
    info["delta"]["log1000"] = {"path": lg, "version": DeltaTable(lg).version(), "write_s": time.time() - t0}

    with open(a.out, "w") as f:
        json.dump(info, f, indent=1)
    print(json.dumps(info, indent=1))


if __name__ == "__main__":
    main()
