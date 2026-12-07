# lake-connector

A C++20 reader and writer for **Apache Iceberg** and a reader for **Delta Lake**, plugged into a small SQL
engine ([nano-rdbms](https://github.com/Other-Now/nano-rdbms)) as an external-table operator. Queries run
directly over lake tables, can join them with local tables, and push predicates down to the manifests.

```sql
CREATE EXTERNAL TABLE big USING ICEBERG LOCATION 'rest:http://localhost:8181/lc.clustered';
CREATE EXTERNAL TABLE ev  USING DELTA   LOCATION '/data/delta/events';
EXPLAIN SELECT COUNT(*) FROM big WHERE id >= 1000000 AND id < 1010000;
-- LakeScan big [iceberg] files 1/63 pushed: id >= 1000000 AND id < 1010000 ...
```

What's in it:

* **Iceberg read**
  - metadata.json → snapshot (current, by id, or as-of a timestamp) → Avro manifest list → Avro
    manifests → data files.
  - Each data file comes with per-column bounds, decoded by field id.
  - Files whose bounds can't match the predicate are skipped.
  - The Avro decoder is my own, about 300 lines; Parquet is decoded with Arrow C++.
* **Iceberg write (append)**
  - Each append writes a Parquet file (with field ids), a manifest and a manifest list.
  - It commits through an **Iceberg REST catalog** with `assert-ref-snapshot-id` and rebases on HTTP 409.
  - An optional idempotency token makes retries safe.
* **Delta read**
  - Replays `_delta_log`: the newest Parquet checkpoint at or below the version, then the JSON commits.
  - `add`/`remove` reconciliation, partition values, and stats-based pruning.
  - Time travel by version.
* **SQL**
  - `CREATE EXTERNAL TABLE … USING ICEBERG|DELTA`.
  - A `LakeScan` operator inside nano-rdbms's Volcano executor; its optimizer picks join order and method.
  - `col op literal` conjuncts are pushed down to file pruning.

Everything ran on one 4-vCPU WSL2 VM with a local-filesystem warehouse. The REST catalog is Apache's
`iceberg-rest-fixture` server (JDBC/SQLite), run from its jar. Reference writers and readers:
- PyIceberg 0.8.1
- delta-rs 0.22.3
- DuckDB 1.1.3 (iceberg and delta extensions)

## Results

### 1. Interop: identical rows (25/25 cases)

Every case compares the multiset of canonicalised rows from lakecat with those from the format's own
library and, where it could run, DuckDB. Full table: [results/interop.md](results/interop.md).

| what | cases | result |
|---|---:|---|
| PyIceberg-written table, each of 3 snapshots, by snapshot id and by as-of timestamp, plus via REST `loadTable` | 7 | identical to PyIceberg; DuckDB identical on the 3 snapshots |
| 2 M-row tables with a range predicate (pruned scan) | 2 | identical to PyIceberg and DuckDB |
| **Table written by lakecat**, mixed with a PyIceberg append (lakecat → lakecat → PyIceberg → lakecat), every snapshot | 4 | PyIceberg reads lakecat's snapshots, and lakecat rebases on PyIceberg's; DuckDB identical |
| delta-rs table: partitioned, 3 appends, a `DELETE` (remove actions), a checkpoint, one more append; every version 0–4, with and without the checkpoint | 10 | identical to delta-rs; DuckDB identical on the latest |
| Delta partition + stats predicate; 1000-commit table | 2 | identical |

SQL: six queries through `lakesql` (Iceberg range scans, Iceberg × local table, Delta × local table,
Iceberg × Delta) return **the same result as DuckDB** on the same tables, with pruning on and off.
Details: [results/sql.md](results/sql.md).

### 2. Pruning with manifest statistics

The same 2,000,000 rows were written by PyIceberg twice, with a 1 MiB target file size: once **sorted by
id** and once **shuffled**. Source: [results/pruning.md](results/pruning.md), median of 5 runs.

| table | predicate | files read | skipped | ms pruned | ms not pruned | speed-up |
|---|---|---:|---:|---:|---:|---:|
| sorted | `id = n/2` | 1/63 | 98% | 5.6 | 83.2 | 14.7× |
| sorted | 0.5% id range | 1/63 | 98% | 5.2 | 92.4 | 17.8× |
| sorted | 5% id range | 4/63 | 94% | 10.5 | 89.9 | 8.5× |
| sorted | 50% id range | 33/63 | 48% | 60.1 | 98.5 | 1.6× |
| sorted | `user_id = 7` (not the sort key) | 54/63 | 14% | 81.9 | 84.8 | 1.0× |
| shuffled | any id predicate | 64/64 | 0% | – | – | 0.9–1.2× (noise) |

The statistics only prune when the data is **clustered on the predicate column**. In the shuffled copy,
every file's [min, max] spans nearly the whole id range. Through SQL, the 0.5% range count takes 9.1 ms
with pushdown and 290.7 ms without (31.8×). On the shuffled copy pushdown makes no difference (1.0×).

### 3. Concurrent commits through the REST catalog

Each commit is one `lakecat append` process (100 rows, one data file). PyIceberg audits the final table,
checking every acked commit's rows and looking for duplicate ids. Source:
[results/commits.md](results/commits.md); 3 trials each for the fault and control rows.

| configuration | acked | killed | **lost acked commits** | duplicated commits | notes |
|---|---:|---:|---:|---:|---|
| 1 / 2 / 4 / 8 writers | all (60–160) | 0 | **0** | 0 | about 28 commits/s whatever the writer count; mean attempts 1 → 1.3 → 1.9 → 2.8, p99 commit 55 ms → 1.35 s |
| 4 writers, **stale rebase** (control) | 160 | 0 | **103, 112, 107** | 0 | the CAS holds, but the manifest list was built from the old parent |
| 4 writers, `kill -9` every ~150 ms | 135–137 | 23–25 | **0** | 0 | 3–6 commits per run landed but were never acked |
| … + retry killed appends **with** commit-id token | 160 | 26–27 | **0** | **0** | 2–5 retries per run found their commit already applied |
| … + retry **without** the token (control) | 160 | 26–28 | 0 | **3, 2, 4** (300 / 200 / 400 rows) | the "landed but unacked" commits are appended twice |

### 4. Delta log replay: with and without checkpoints

The table has 1,000 single-file append commits. delta-rs writes a checkpoint every 100 commits, at
versions 99, 199 and so on. Source: [results/delta_replay.md](results/delta_replay.md). Warm = median of
20 in-process repeats; cold = the first plan in a fresh process.

| version | log files read (ckpt / JSON only) | warm ms (ckpt) | warm ms (JSON only) | speed-up | cold ms (ckpt) |
|---:|---:|---:|---:|---:|---:|
| 50 | 51 / 51 (no checkpoint yet) | 2.37 | 2.48 | 1.0× | 2.91 |
| 99 | 1 / 100 | 2.60 | 3.74 | 1.4× | 6.01 |
| 150 | 52 / 151 | 3.65 | 4.41 | 1.2× | 7.03 |
| 500 | 2 / 501 | 5.45 | 14.44 | 2.7× | 8.52 |
| 999 | 1 / 1000 | 7.42 | 24.80 | 3.3× | 12.20 |

On a local disk a JSON commit costs about 20 µs, so checkpoints only pay off once hundreds of commits
pile up. The first checkpoint read in a process also pays about 3–5 ms of Arrow initialisation, which
made checkpoints look *slower* in my first, one-process-per-run benchmark. On object storage each JSON
commit is a GET, and the gap would be much larger; **that was not measured here**.

## How it was verified

* **Unit tests** (`lake_tests`):
  - Avro round trip over every type, both codecs;
  - Iceberg bound encoding;
  - predicate parsing;
  - a 20,000-case brute-force check that `may_match()` never skips a file with a matching row.
* **Interop:** `scripts/interop.py` (above). **SQL:** `scripts/sql_check.py`. **Chaos:**
  `scripts/commit_chaos.py` / `chaos_matrix.py`.
* **CI** (`.github/workflows/ci.yml`) fetches the REST catalog jar and runs `QUICK=1 scripts/run_all.sh`:
  smaller tables, everything else the same. The first run (47802634446, ubuntu-24.04) reproduced the
  main results independently:
  - unit tests pass;
  - interop 25/25 identical;
  - stale-rebase control: 115 acked commits lost;
  - retry with the token: 0 duplicates; retry without it: 3 duplicated commits.

## Bugs and surprises

1. **A retry that rebases the pointer but not the content loses commits.** On a 409, the control writer
   refreshes the parent snapshot id and the sequence number, but reuses the manifest list it built from
   the old parent. Every requirement the catalog checks still holds, so the commit is accepted, and the
   concurrent writers' files fall out of the table: 103–112 of 160 acked commits lost. The CAS protects
   the pointer; the writer has to rebuild the manifest list from the new parent's manifests.
2. **Killed after the catalog applied the commit, before the ACK.** A naive retry duplicates those
   appends. The fix is a `lakecat.commit-id` token in the snapshot summary. It is checked before the
   first attempt **and after every 409**, because the dead run's POST can still be applied after the
   retry has read the table. Both CASes can't succeed, so re-checking on conflict closes the window.
3. **Checkpoints looked slower than JSON replay.** The cause was cold-start cost (Arrow's first use)
   inside a per-process benchmark; warm, the checkpoint wins 3.3× at v999. Reading only 9 of the
   checkpoint's 47 leaf columns saved about 0.4 ms: real, but not the explanation.
4. **The checkpoint read as empty** (500 rows instead of 3,189). parquet-arrow's `ReadTable(indices)`
   takes *leaf* column indices, and on the nested checkpoint schema the top-level indices selected the
   wrong leaves. Fixed by mapping fields to leaves through the schema manifest.
5. **A dangling pointer in the idempotency check.** `json::value("snapshots", …)` returns a copy, so the
   pointers I took into it dangled, and the token check failed under load with a JSON type error.
6. **The REST catalog ignored `REST_PORT`.** It reads the catalog property `rest.port`, which has to be
   passed as `CATALOG_REST_PORT`.

## Limits (deliberate)

* **Storage and environment:**
  - local filesystem only: no S3/MinIO, no ranged reads;
  - one VM; timings include noise of ±20–30% between runs;
  - commit throughput is bounded by one process per commit and a SQLite-backed catalog.
* **Formats not supported** (the readers refuse them with an error):
  - Iceberg delete files (merge-on-read) and format v3;
  - Delta deletion vectors and column mapping.
* **Writer:** unpartitioned Iceberg v2 tables only. No compaction, no snapshot expiry, no orphan-file
  cleanup.
* **Pruning:** per file only. Manifest-level pruning with partition summaries isn't implemented; the test
  tables are unpartitioned.
* **SQL engine:**
  - nano-rdbms has only INT and TEXT and no NULL, so double columns aren't exposed, and a NULL in an
    exposed column is an error;
  - the optimizer gets row counts but no column statistics for lake tables.
* **Reference writers:** **Spark was not used**; PyIceberg and delta-rs were.

## Layout

```
src/        avro, iceberg (read), iceberg_write (append + REST commit), delta, parquet_io, lake (pruning), http
engine/     nano-rdbms (vendored, see engine/README.md) + lake_source.cpp (LakeScan, pushdown)
tools/      lakecat (CLI), lakesql (SQL shell)
scripts/    run_all.sh, rest_catalog.sh, fetch_rest_jar.sh, make_tables.py, interop.py, sql_check.py,
            bench_prune.py, bench_delta.py, commit_chaos.py, chaos_matrix.py
results/    the tables above (+ raw logs)
docs/NOTES.md   how Iceberg and Delta work, the stories, likely questions
```

## Build and run

```bash
python -m venv venv && . venv/bin/activate && pip install -r requirements.txt   # pyarrow ships Arrow C++
scripts/fetch_rest_jar.sh                    # iceberg-rest-adapter.jar from the official image, no Docker
scripts/run_all.sh                           # build, tests, catalog, tables, interop, SQL, benchmarks, chaos
```

```bash
lakecat iceberg rest:http://localhost:8181/lc.events --where "id >= 100 and category = 'music'"
lakecat iceberg /wh/lc/events --as-of 1796638515000 --out count
lakecat delta /data/delta/events --version 3 --no-checkpoint
lakecat append --catalog http://localhost:8181 --table lc.events --rows 1000 --commit-id job-42
lakesql --timing script.sql
```
