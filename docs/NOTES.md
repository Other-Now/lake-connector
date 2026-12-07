# lake-connector: study sheet

One sitting before an interview. The README has the numbers; this explains them and the formats.

## 1. Iceberg in six sentences

1. A table is a pointer (held by a **catalog**) to the current `metadata.json`. That file holds the
   schemas, partition specs, every snapshot, and `refs.main` → the current snapshot.
2. A **snapshot** points to one **manifest list** (Avro): one row per manifest, with row/file counts and
   the sequence number it was added at.
3. A **manifest** (Avro) lists data files. Each entry carries status (added/existing/deleted), the file
   path, record count, and per-column `lower_bounds` / `upper_bounds` / null counts, keyed by **field id**.
4. Readers resolve columns by field id, never by name or position. The Parquet files carry
   `PARQUET:field_id`, so renaming a column is metadata-only.
5. A **commit** writes new files (data, manifest, manifest list) and then swaps the catalog pointer
   atomically: "set main to S2 if it is still S1". Everything before the swap is invisible, so a writer
   that dies mid-commit leaves only orphan files.
6. **Time travel** = pick another snapshot: by id, or the last entry of `snapshot-log` at or before a
   timestamp.

Bounds are encoded as single values: int/date are 4-byte little-endian, long/timestamp 8-byte LE, strings
raw UTF-8. String bounds may be truncated (`truncate(16)`): the lower bound is a prefix, and the upper
bound is a prefix with its last character incremented. Both stay safe for pruning.

## 2. Delta in four sentences

1. `_delta_log/000…N.json` holds one JSON action per line: `add`, `remove`, `metaData`, `protocol`,
   `commitInfo`, `txn`.
2. State at version V = replay of every action from 0 to V. An `add` inserts a path, a `remove` deletes
   it, and the last `metaData` wins.
3. A **checkpoint** (`N.checkpoint.parquet`) is that state materialised at version N, with one row per
   live `add`. Readers start from the newest checkpoint ≤ V, then replay the JSON commits after it.
   `_last_checkpoint` is a hint for finding it.
4. Per-file stats (`numRecords`, `minValues`, `maxValues`, `nullCount`) are a JSON *string* inside
   `add.stats`. Partition columns are not in the Parquet files at all; they come from
   `add.partitionValues`.

Commit atomicity in Delta = "create `N+1.json` only if it doesn't exist" (put-if-absent). Iceberg puts
the CAS in the catalog instead.

## 3. What I built, and the shape of each piece

| piece | what it does |
|---|---|
| `avro.cpp` | OCF reader/writer: zigzag varints, blocks, sync markers, null/deflate codecs, unions, named types. About 300 lines; manifests decode to `nlohmann::json`. |
| `iceberg.cpp` | metadata → snapshot (current / id / as-of) → manifest list → manifests → `DataFile{path, records, lower[], upper[]}`; bounds by field id |
| `delta.cpp` | list `_delta_log`, newest checkpoint ≤ V through Arrow (only 9 of 47 leaf columns), then JSON replay; stats and partition values become bounds |
| `lake.cpp` | `may_match()`: can any row in [lo, hi] satisfy `col op lit`? Missing stats → keep the file |
| `parquet_io.cpp` | Arrow `FileReader` for reads (columns matched by field id); `write_parquet` with field ids |
| `iceberg_write.cpp` | append: data file → manifest → manifest list → REST commit with `assert-ref-snapshot-id`; 409 → re-read and rebase |
| `engine/lake_source.cpp` | nano-rdbms `ExternalSource`: pushes `col op literal` down, pulls one data file at a time |

## 4. The stories (all measured)

1. **Pruning depends on physical layout, not on having stats.** The same 2 M rows: sorted by id, a 0.5%
   range reads 1 of 63 files (11–17×). Shuffled, every file's [min, max] covers nearly the whole id range,
   so 0 of 64 are skipped. On a column the data isn't sorted by (`user_id`), even the sorted table prunes
   only 14%. *What to say:* stats are only as good as the clustering, which is why Iceberg has sort
   orders and Z-order. Writing sorted is what makes pruning work.
2. **The "lost update" a naive retry causes.** On a 409, the correct writer re-reads the table and
   rebuilds its manifest list from the new parent's manifests. The control (`--stale-rebase`) refreshes
   only the parent id and sequence number, and keeps the manifest list it built from the old parent. The
   catalog accepts it (every requirement holds), and the other writers' files silently drop out of the
   table: 103–112 of 160 acked commits lost with 4 writers. The CAS protects the *pointer*, not the
   *content*; a correct rebase is the writer's job.
3. **Killed after the commit, before the ACK.** With `kill -9` every ~150 ms, a few commits landed that
   the writer never acknowledged. A client that retries those appends them twice (duplicates measured).
   Fix: an idempotency token in the snapshot summary (`lakecat.commit-id`), checked before the first
   attempt *and after every 409*. The check after a 409 is needed because the dead run's POST can still
   be applied after the retry read the table. Its CAS and ours can't both win, so re-checking after
   each conflict closes the window. With the token: 0 duplicates.
4. **Checkpoints barely helped at first: a cold-start artefact.** A per-process benchmark showed that
   reading the 100-row checkpoint at v99 was *slower* than replaying 100 JSON files. Planning the same
   version repeatedly in one process showed why: the first Arrow use costs about 4–5 ms, paid once.
   Warm, the checkpoint wins (3.3× at v999). Projecting checkpoint columns (47 → 9 leaves) saved only
   about 0.4 ms, so it's a detail, not the fix. On a local disk a JSON commit costs about 20 µs. On S3
   each one is a GET (about 10–50 ms), and that is where checkpoints really matter; I did not measure
   S3.
5. **Two bugs worth telling.**
   - `ReadTable(indices)` in parquet-arrow takes *leaf* column indices. On the nested checkpoint schema
     my top-level indices selected the wrong leaves, and the checkpoint looked empty: 500 rows instead
     of 3,189. Fixed by mapping fields to leaves through the schema manifest.
   - `json::value("snapshots", json::array())` returns a *copy*, so the pointers I kept into it dangled.
     That broke the idempotency check under load with a type error.

## 5. Things to say plainly

* Local filesystem only: no S3/MinIO, no ranged reads. The REST catalog is the official Apache test
  server (JDBC/SQLite) run from its jar, not a production catalog.
* Reference writers are PyIceberg 0.8.1 and delta-rs 0.22.3. **Spark was not used.**
* Not supported (the readers refuse them with an error):
  - Iceberg delete files (merge-on-read);
  - Delta deletion vectors;
  - column mapping;
  - Iceberg format v3.
* The writer only handles unpartitioned v2 tables.
* No manifest-level pruning with partition summaries (the test tables are unpartitioned); pruning is
  per file.
* The SQL engine only has INT and TEXT and no NULLs, so double columns aren't exposed, and a NULL in an
  exposed column is an error. The optimizer has no column stats for lake tables.
* All timings: one 4-vCPU WSL2 VM, warm page cache. Commit throughput is bounded by process startup
  (one `lakecat` process per commit) and the SQLite-backed catalog.

## 6. Likely questions

* *How does Iceberg make a commit atomic?* New immutable files, then one CAS on the catalog pointer.
  Readers only ever follow the pointer.
* *What does assert-ref-snapshot-id buy you?* Optimistic concurrency: the commit only applies if main
  hasn't moved. On a 409 you rebase: re-read, rebuild the manifest list, retry.
* *Why sequence numbers?* For delete files: an equality or position delete applies only to data with a
  lower sequence number. New manifests leave them null, and readers inherit them from the manifest
  list, so a rebase only rewrites the manifest list.
* *Iceberg vs Delta, metadata-wise?* Iceberg uses a tree (metadata → manifest list → manifests), and
  planning cost scales with the manifests touched. Delta uses a log plus checkpoints, and planning
  cost scales with the commits since the last checkpoint. Iceberg needs a catalog CAS; Delta needs
  put-if-absent on storage.
* *How would you make planning faster at scale?*
  - Manifest-level pruning on partition summaries.
  - Parallel manifest reads.
  - Caching manifests across queries; they're immutable.
  - For Delta: frequent checkpoints, and reading only the columns you need.
* *What's missing for production?*
  - Object storage with ranged reads and retries.
  - Delete files / deletion vectors.
  - Partitioned writes, and compaction plus orphan-file cleanup.
  - Stats for the optimizer.
