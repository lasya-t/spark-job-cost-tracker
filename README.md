# spark-job-cost-tracker

Working out what Spark jobs cost and *why*, from nothing but the Spark event log. Every job runs under a
job group naming the workload and the team that owns it. A parser turns the log into one row per task.
From those rows the report gives core-seconds, wall time, utilisation and shuffle/spill per workload and
team, plus a few rules that name the likely problem.

To check the rules, eight workloads run with known problems planted in some of them:

| workload | team | planted problem |
|---|---|---|
| daily_usage_agg | billing | – |
| skewed_join | fraud | skew: 40% of usage rows belong to one test SIM |
| skewed_join_with_aqe | fraud | same data, adaptive query execution's skew-join handling on |
| join_without_broadcast | marketing | a 200k-row dimension shuffled instead of broadcast |
| join_with_broadcast | marketing | – |
| reused_without_cache | network | the same filtered input recomputed three times |
| reused_with_cache | network | – |
| wide_sort_few_partitions | billing | a wide sort squeezed into 2 partitions, so it spills |

## Results

`python -m sparkcost` (6M usage rows, `local[2]`, 1 GB driver). One run; Spark timings move between runs.

| team | workload | core-s | wall s | utilisation | rows read | shuffle MB | spill MB |
|---|---|---|---|---|---|---|---|
| billing | daily_usage_agg | 2.9 | 1.9 | 0.77 | 6.0M | 5 | 0 |
| billing | wide_sort_few_partitions | **17.9** | 9.1 | 0.98 | 6.0M | 474 | **766** |
| fraud | skewed_join | 7.4 | 4.8 | 0.78 | 6.2M | 70 | 21 |
| fraud | skewed_join_with_aqe | 4.6 | 2.5 | 0.91 | 6.2M | 70 | 44 |
| marketing | join_without_broadcast | 4.9 | 2.8 | 0.89 | 6.2M | 77 | 0 |
| marketing | join_with_broadcast | **0.8** | 0.6 | 0.68 | 6.2M | **0** | 0 |
| network | reused_without_cache | 4.1 | 2.5 | 0.83 | **18.0M** | 10 | 0 |
| network | reused_with_cache | 5.9 | 3.4 | 0.86 | 6.0M | 10 | 0 |
| unknown | untagged | 6.0 | 3.6 | 0.83 | 6.2M | 0 | 0 |

**Planted vs flagged**

| workload | planted | flagged | caught |
|---|---|---|---|
| skewed_join | skew | skew, shuffle, spill | yes |
| join_without_broadcast | shuffle | shuffle | yes |
| reused_without_cache | rescan | rescan | yes |
| wide_sort_few_partitions | spill | spill, shuffle | yes |
| skewed_join_with_aqe | – | shuffle, spill | – |
| the three clean workloads | – | – | – |

The skew rule's evidence: in stage 13 the slowest task took 1,639 ms against a median of 134 ms.

What this shows:

- **Every planted problem was caught, and the clean workloads raised nothing.** The extra flags aren't all
  noise. Both skewed joins really do shuffle a dimension that could be broadcast, and the hot partition of
  the skewed join really spills. The `shuffle` flag on the wide sort is a false positive: that shuffle is
  the deliberate `repartition(2)`.
- **Broadcasting the dimension cut cost by 84%** (4.9 → 0.8 core-seconds) and removed the shuffle entirely.
  It's the cheapest fix in the table.
- **AQE's skew handling saved 38%** of core-seconds (7.4 → 4.6) with no code change and the skew flag went
  away. It spilled more, though, because it splits the hot partition into pieces that still have to be sorted.
- **Caching made it worse.** The rescan rule correctly sees the input read three times (18M rows for a 6M-row
  table), but the cached version cost 44% *more* (4.1 → 5.9 core-seconds). Building the in-memory
  columnar cache costs more than re-reading a small local Parquet file twice. A rule can say that work is
  repeated; it can't say the fix pays off. That needs a measurement like this one.
- **"Untagged" is a real line item.** Writing the inputs ran outside any job group, and with nobody to
  bill it came to 6.0 core-seconds. In a shared cluster that is the work nobody owns.

### Notes on the log

- Spark 4 writes compressed (zstd) event logs by default; the session turns compression off so plain Python
  can read them.
- For Parquet scans on a local filesystem, `Input Metrics → Bytes Read` stays near zero, so rows read
  (`Records Read`) is the input measure.
- Some jobs listed in `SparkListenerJobStart` have stages that were skipped (their shuffle output already
  existed). Cost comes from task-end events, so skipped stages cost nothing, as they should.
- With AQE, jobs can overlap; wall time merges overlapping job spans instead of adding them up.

Dollar figures use an illustrative $0.10 per core-hour. On a real cluster, "billed" is wall time × cores
reserved, which is why utilisation matters.

## Layout

```
src/sparkcost/workloads.py   Spark session with event logging, inputs, the eight workloads
src/sparkcost/eventlog.py    event log → tasks and jobs
src/sparkcost/report.py      cost table, rules, scorecard
tests/                       parser and rules on a handmade log, plus a small real Spark run
```

## Run

Needs Java 17+.

```
pip install -r requirements.txt
PYTHONPATH=src python -m sparkcost        # optional scale argument, default 3
pytest -q
```

## Limits

One machine with two cores, so skew costs less wall time here than on a cluster, where one straggler can
hold every other executor idle. The rule thresholds were set by hand for this data.
