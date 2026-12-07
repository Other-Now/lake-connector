| configuration | attempted | acked | killed | lost acked commits | duplicated commits | committed but unacked | commits/s | attempts mean / max | commit p50 / p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 writer | 60 | 60 | 0 | 0 | 0 | 0 | 23.5 | 1 / 1 | 41.3 / 54.5 |
| 2 writers | 80 | 80 | 0 | 0 | 0 | 0 | 28.1 | 1.34 / 3 | 52.6 / 331.6 |
| 4 writers | 160 | 160 | 0 | 0 | 0 | 0 | 28.5 | 1.94 / 8 | 64.6 / 818.5 |
| 8 writers | 160 | 160 | 0 | 0 | 0 | 0 | 28.9 | 2.8 / 18 | 78.0 / 1352.4 |
| 4 writers, stale rebase (control) | 160 | 160 | 0 | 103 | 0 | 0 | 29.9 | 1.77 / 9 | 78.4 / 1076.9 |
| 4 writers, stale rebase (control) | 160 | 160 | 0 | 112 | 0 | 0 | 22.9 | 1.67 / 6 | 85.1 / 642.8 |
| 4 writers, stale rebase (control) | 160 | 160 | 0 | 107 | 0 | 0 | 24.6 | 1.71 / 8 | 77.4 / 709.8 |
| 4 writers, kill -9 every ~150 ms, no retry | 160 | 136 | 24 | 0 | 0 | 5 | 34.0 | 1.6 / 7 | 50.3 / 573.8 |
| 4 writers, kill -9 every ~150 ms, no retry | 160 | 135 | 25 | 0 | 0 | 6 | 33.2 | 1.55 / 5 | 51.5 / 461.3 |
| 4 writers, kill -9 every ~150 ms, no retry | 160 | 137 | 23 | 0 | 0 | 3 | 50.9 | 1.53 / 4 | 48.9 / 311.1 |
| 4 writers, kill -9 + retry with commit-id token | 160 | 160 | 27 | 0 | 0 | 0 | 34.6 | 1.47 / 7 | 49.7 / 413.0 |
| 4 writers, kill -9 + retry with commit-id token | 160 | 160 | 26 | 0 | 0 | 0 | 36.6 | 1.54 / 7 | 49.1 / 376.5 |
| 4 writers, kill -9 + retry with commit-id token | 160 | 160 | 26 | 0 | 0 | 0 | 36.3 | 1.53 / 7 | 49.3 / 377.4 |
| 4 writers, kill -9 + retry without token (control) | 160 | 160 | 28 | 0 | 3 | 0 | 35.6 | 1.7 / 5 | 53.4 / 478.7 |
| 4 writers, kill -9 + retry without token (control) | 160 | 160 | 26 | 0 | 2 | 0 | 36.1 | 1.6 / 7 | 50.2 / 462.7 |
| 4 writers, kill -9 + retry without token (control) | 160 | 160 | 28 | 0 | 4 | 0 | 47.2 | 1.62 / 6 | 49.8 / 443.5 |

Each commit = one `lakecat append` process (100 rows, one data file) against the Iceberg REST catalog (JDBC/SQLite) on the same 4-vCPU WSL2 VM. Audit with PyIceberg. 'committed but unacked' = the catalog applied it but the writer was killed before printing ACK.
