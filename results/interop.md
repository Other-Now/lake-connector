| case | rows (lakecat) | reference | ref rows | DuckDB rows | files scanned | match |
|---|---:|---|---:|---:|---:|---|
| iceberg events snapshot 1 (--snapshot) | 1000 | PyIceberg | 1000 | 1000 | 1/1 | yes |
| iceberg events snapshot 1 (--as-of timestamp) | 1000 | PyIceberg | 1000 | n/a |  | yes |
| iceberg events snapshot 2 (--snapshot) | 2000 | PyIceberg | 2000 | 2000 | 2/2 | yes |
| iceberg events snapshot 2 (--as-of timestamp) | 2000 | PyIceberg | 2000 | n/a |  | yes |
| iceberg events snapshot 3 (--snapshot) | 3000 | PyIceberg | 3000 | 3000 | 3/3 | yes |
| iceberg events snapshot 3 (--as-of timestamp) | 3000 | PyIceberg | 3000 | n/a |  | yes |
| iceberg events current (via REST loadTable) | 3000 | PyIceberg | 3000 | n/a | 3/3 | yes |
| iceberg clustered WHERE id in [1.00M, 1.01M) | 10000 | PyIceberg | 10000 | 10000 | 1/63 | yes |
| iceberg shuffled WHERE id in [1.00M, 1.01M) | 10000 | PyIceberg | 10000 | 10000 | 64/64 | yes |
| iceberg written: after lakecat append #1 | 1000 | PyIceberg | 1000 | n/a | 1/1 | yes |
| iceberg written: after lakecat append #2 | 2000 | PyIceberg | 2000 | n/a | 2/2 | yes |
| iceberg written: after pyiceberg append #3 | 3000 | PyIceberg | 3000 | n/a | 3/3 | yes |
| iceberg written: after lakecat append #4 | 4000 | PyIceberg | 4000 | 4000 | 4/4 | yes |
| delta events version 0 | 1000 | delta-rs | 1000 | n/a | 4/4 | yes |
| delta events version 0 (JSON replay only) | 1000 | delta-rs | 1000 | n/a | 4/4 | yes |
| delta events version 1 | 2000 | delta-rs | 2000 | n/a | 8/8 | yes |
| delta events version 1 (JSON replay only) | 2000 | delta-rs | 2000 | n/a | 8/8 | yes |
| delta events version 2 | 3000 | delta-rs | 3000 | n/a | 12/12 | yes |
| delta events version 2 (JSON replay only) | 3000 | delta-rs | 3000 | n/a | 12/12 | yes |
| delta events version 3 | 2689 | delta-rs | 2689 | n/a | 4/4 | yes |
| delta events version 3 (JSON replay only) | 2689 | delta-rs | 2689 | n/a | 4/4 | yes |
| delta events version 4 | 3189 | delta-rs | 3189 | 3189 | 8/8 | yes |
| delta events version 4 (JSON replay only) | 3189 | delta-rs | 3189 | n/a | 8/8 | yes |
| delta events WHERE category='music' AND id>=1500 | 455 | delta-rs | 455 | n/a | 2/8 | yes |
| delta log1000 (1000 commits, checkpoints) | 10000 | delta-rs | 10000 | 10000 | 1000/1000 | yes |

25/25 cases identical (multiset of canonicalised rows).
