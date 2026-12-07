# engine/: nano-rdbms, vendored

These files are copied from [nano-rdbms](https://github.com/Other-Now/nano-rdbms) at commit `3466792`
(`src/`). They provide the buffer pool, B+ tree, SQL parser, Selinger-style optimizer and Volcano executor.

The changes made to integrate lake tables are kept small:

| file | change |
|---|---|
| `catalog.hpp` | `ExternalSource` interface; `TableInfo::ext` (set for external tables, `heap` stays null) |
| `sql.hpp`, `sql.cpp` | `CREATE EXTERNAL TABLE t USING ICEBERG\|DELTA LOCATION '...'` |
| `database.cpp` | runs that statement; `INSERT`/`CREATE INDEX` on an external table fail; `ANALYZE` refreshes its row count; `SET lake_prune = on\|off` |
| `planner.cpp` | a scan of an external table becomes `ext->make_scan()` (and `LakeScan ...` in EXPLAIN) |
| `lake_source.{hpp,cpp}` | **new**: the LakeScan operator, predicate pushdown and type mapping |

The optimizer has no column statistics for external tables (only the row count from the manifests or the
Delta log), so its selectivity estimates for them use nano-rdbms's defaults.
