| query | rows | result | ms (pruning on) | ms (pruning off) | speed-up | same as DuckDB |
|---|---:|---|---:|---:|---:|---|
| range count on clustered Iceberg table | 1 | 10000 | 9.1 | 290.7 | 31.8× | yes |
| same range on the shuffled copy | 1 | 10000 | 361.2 | 365.0 | 1.0× | yes |
| Iceberg x local table join + filters | 1 | 49809 | 63.9 | 279.3 | 4.4× | yes |
| Delta x local table join | 1 | 1628 | 4.2 | 4.5 | 1.1× | yes |
| Iceberg x Delta join on id | 1 | 316 | 9.1 | 7.0 | 0.8× | yes |
| Delta partition + stats pushdown, ordered rows | 26 | (26 rows) | 1.5 | 4.7 | 3.2× | yes |

lakesql wall time per statement (median of 5, in one process, warm cache).

EXPLAIN output:

```
LakeScan big [iceberg] files 1/63 pushed: id >= 1000000 AND id < 1010000 filter: big.id >= 1000000 AND big.id < 1010000  (rows=222222 cost=226000000)
LakeScan shuf [iceberg] files 64/64 pushed: id >= 1000000 AND id < 1010000 filter: shuf.id >= 1000000 AND shuf.id < 1010000  (rows=222222 cost=226000000)
NestedLoopJoin cond: b.category = c.name  (rows=3333 cost=190257251)
  LakeScan b [iceberg] files 7/63 pushed: id < 200000 filter: b.id < 200000  (rows=666667 cost=182000000)
  SeqScan c filter: c.dept = 'toys'  (rows=1 cost=364)
NestedLoopJoin cond: e.category = c.name  (rows=16 cost=260121)
  LakeScan e [delta] files 8/8  (rows=3189 cost=220041)
  SeqScan c filter: c.dept = 'media'  (rows=1 cost=364)
HashJoin build=right on i.id = e.id  (rows=15945 cost=2151397)
  LakeScan e [delta] files 8/8  (rows=3189 cost=220041)
  LakeScan i [iceberg] files 3/3 pushed: user_id < 100 filter: i.user_id < 100  (rows=1000 cost=273000)
LakeScan ev [delta] files 1/8 pushed: category = music AND id >= 3400 filter: ev.category = 'music' AND ev.id >= 3400  (rows=5 cost=360357)
```
