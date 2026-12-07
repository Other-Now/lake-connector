| table | predicate | rows | files read | skipped | plan ms | total ms (pruned) | total ms (no pruning) | speed-up |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| clustered | point id = n/2 | 1 | 1/63 | 98% | 2.3 | 5.6 | 83.2 | 14.7× |
| clustered | 0.5% range | 10000 | 1/63 | 98% | 2.0 | 5.2 | 92.4 | 17.8× |
| clustered | 5% range | 100000 | 4/63 | 94% | 2.0 | 10.5 | 89.9 | 8.5× |
| clustered | 50% range | 1000000 | 33/63 | 48% | 2.1 | 60.1 | 98.5 | 1.6× |
| clustered | non-key column (user_id = 7) | 21 | 54/63 | 14% | 2.1 | 81.9 | 84.8 | 1.0× |
| shuffled | point id = n/2 | 1 | 64/64 | 0% | 2.1 | 95.9 | 87.7 | 0.9× |
| shuffled | 0.5% range | 10000 | 64/64 | 0% | 2.1 | 105.6 | 101.0 | 1.0× |
| shuffled | 5% range | 100000 | 64/64 | 0% | 2.1 | 122.9 | 139.0 | 1.1× |
| shuffled | 50% range | 1000000 | 64/64 | 0% | 2.6 | 138.9 | 170.6 | 1.2× |
| shuffled | non-key column (user_id = 7) | 21 | 60/64 | 6% | 2.6 | 129.9 | 83.0 | 0.6× |

lakecat `--out count`, median of 5 runs, warm page cache, local filesystem. Same rows in both tables; only the physical order differs.
