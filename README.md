# Compactor

Merges the small files of an Apache Iceberg table only once its queries have paid for the merge.

Every write to a data lake table adds a file, and every query has to open each one. Merging them
into bigger files fixes that, but costs compute. Open source tools decide by a fixed rule, such as
a number of files or a timer, and never look at whether anyone reads the table.

## Results

Replayed on [Redset](https://github.com/amazon-science/redset), Amazon's published log of real
warehouse queries. The rule was designed on 25 clusters and then frozen. These numbers are from
clusters it had never seen: 34 clusters, 2,061 tables, 539,621 writes, 433,230 queries.
"Tuned" is the fixed rule that did best on the first 30 days. Scores are from the next 60.

| Rule | Opening small files | Merging | Total compute |
|---|---|---|---|
| **Compactor** | 9.9 h | 26.1 h | **36.0 h** |
| Every 50 files (tuned) | 14.7 h | 35.1 h | 49.8 h |
| Every 24 hours | 49.6 h | 37.7 h | 87.3 h |
| Never | 987.9 h | 0 | 987.9 h |

- **28% less compute than the tuned rule** (95% range over clusters: 17% to 48%), and cheaper in 31 of 34 clusters.
- **Never more than 2.0 times the best possible.** For 1,003 stretches of 60 writes I computed the
  cheapest schedule in hindsight. Compactor cost 1.27 times that in total, the tuned rule 2.83 times.
- **451 tables were written and never read.** The fixed rule spent 3.4 hours merging them. Compactor spent nothing.

**What I had to assume.** Redset does not say how large each write was. The table above assumes 2 MB
for a typical write. With 0.2 MB the saving is 40% (20% to 59%). With 20 MB it is 8%, and the range,
-26% to 57%, includes no saving at all.

## Try it

```
python -m venv .venv
.venv/Scripts/pip install -e .[dev]
npm --prefix web install && npm --prefix web run build
.venv/Scripts/compactor serve          # http://127.0.0.1:8806
.venv/Scripts/compactor tend ./lake shop.orders queries.csv
.venv/Scripts/compactor fetch          # reads the needed columns of Redset, about 2 minutes
.venv/Scripts/compactor study          # 2 minutes on 7 processes
.venv/Scripts/compactor measure        # 4 minutes
```

`tend` needs a folder with an Iceberg catalog in SQLite and a file with the time of each query.

## The rule

1. **Rent.** Each query charges every small file the time it takes to open it.
2. **Merge when paid.** A group is merged when its files have paid as much rent as the merge costs.
   This is the classic rent-or-buy argument: waiting costs at most about as much as merging.
3. **Credit.** Fresh files have to be rewritten once anyway if the table stays in use, so waiting for
   that part is a waste. But staying in use is a guess. The rule may guess only with credit, which is
   what earlier merges of the same table have already spared its queries. A new table has none.
4. **Old files wait.** A file that was merged before joins again only when it has paid for that.

All of it is worked out from the table's own snapshots and the query times (`worker.py`), so
nothing is lost in a restart.

## Merging safely

PyIceberg can commit a replacement of files but has no merge command. `worker.py` adds one:
- Rows added during a merge are kept, and commits retry.
- If any of the files was deleted from during the merge, nothing is changed. Otherwise the deleted
  rows would come back, because the merged file is newer than the delete.
- A crash before the commit leaves the table as it was, plus one unused file on disk.

## Where the prices come from

`compactor measure` builds real Iceberg tables behind a file server that waits 0.1 s before each
answer, about what [AWS reports](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html)
for small objects (the smallest are often faster, so the study also tries 0.03 s). One more file adds 5.3 ms to a DuckDB query. A merge takes 1.2 s plus 35 ms for
each MB. Playing 262 queries on real tables, the model got the number of merges exactly right and was
too optimistic about time: it predicted 22.4 s saved, and 18.5 s were.

## What I got wrong on the way

- My first rule, without credit, looked good until I included a table with 160,188 writes. There it
  cost twice as much as a fixed rule.
- Charging queries for full-size files as well hid every difference, as no rule can avoid those.

## Limits

- Costs are seconds on one laptop with a pretend object store, not a cloud bill.
- A table is treated as one partition, and a query is assumed to open all of its small files. Queries that skip files make merging worth less.
- The best schedule in hindsight merges only neighbouring files, so a slightly better one may exist.
- Old files stay on disk until snapshots expire, which is a separate job.
- Databricks and Snowflake sell closed versions of this. I could not compare with them.

Closest published work: [AutoComp](https://arxiv.org/abs/2504.04186) ranks tables by heuristics.
[Smart Compaction](https://arxiv.org/abs/2608.08639) predicts how many files a merge removes, and
notes that query patterns are not modelled. [OReO](https://arxiv.org/abs/2405.04984) gives
worst-case guarantees for changing sort order.

## Tests

`pytest -n 7` runs 24 tests. The hindsight solver is checked against trying every possible merge. The
Iceberg tests write, delete and crash in the middle of real merges.

Redset © 2024 Amazon, CC BY-NC 4.0. It is read from Amazon's bucket and not included here.
