# January 2024 experiment

## Source and machine

The [TLC yellow taxi file](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet)
has SHA-256 `c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510`.
The [A1 audit](A1.md) accounts for the raw 2,964,624 rows. Filtering the
accepted records by New York pickup month leaves 2,952,580. For each row,
seed 8100 produces a delay of 0–3,600 seconds from pickup. Real feed delays
could have a very different distribution.

The local host has an Intel i3-8100 and 15 GiB reported memory. Runs used
Python 3.14.4, PyArrow 26.0.1, DuckDB 2.0.1, PyIceberg 0.11.1 and LightGBM
4.7.0. See [pinned versions](../requirements-lock.txt) and [run log](../PROGRESS.md).

## A2 · Cost of a 15-minute count

The [query](../sql/counts.sql) groups by zone and UTC window start. Windows
include their left endpoint. Daily splits produced 35 files (36,511,033
bytes). Monthly compaction produced five (33,268,331 bytes). A two-way
EXCEPT ALL check preserved row multiplicity. The query plan scanned one
monthly file out of five. The four other months contain the 18 anomalous
pickups. [Compaction evidence](evidence/report.json)

The result has 199,572 nonempty groups. A local SQLite catalog stores
Iceberg metadata. Reading snapshot 2444539726329802323 back and sorting
it matched the Parquet table, including on a second run.

Each engine runs in a separate process. Measure the first query separately
and take the median of three subsequent trials. Timings include sorted
collection into Python and exclude engine startup, relation registration
and equality checks. OS caches are uncontrolled. Peak RSS covers the whole
process, including the reference rows. JVM and Python peaks may occur at
different times. Comparable bytes scanned were unavailable.

| Engine | First query | Warm trials (s) | Warm median | Python peak RSS | JVM peak RSS |
| --- | ---: | --- | ---: | ---: | ---: |
| [DuckDB 2.0.1](evidence/duckdb.json) | 0.124 s | 0.122, 0.115, 0.117 | 0.117 s | 241,784 KiB | N/A |
| [PySpark 4.1.1](evidence/spark.json) | 3.844 s | 1.397, 1.119, 1.028 | 1.119 s | 288,120 KiB | 723,624 KiB |

Both engines matched every sorted reference row in all four runs per
engine. Spark ran on local[2] with Temurin 21.0.13.1+2 and used Hadoop's
built-in Java classes. Its warm median was 9.57 times DuckDB's. Keep
DuckDB for this single-machine workload. This comparison includes the
cost of collecting 199,572 groups into Python and says little about
distributed workloads or larger datasets.

## A3 · Crash and repair

A file queue orders trips by simulated arrival and source position.
Each replay owns one immutable file hash, so its one-based row number
is a unique key within the run. The watermark trails the maximum pickup
seen by 30 minutes. Older pickups enter a repair table. The consumer writes
deduplicated events, repairs and on-time counts in one database transaction,
then publishes the queue offset separately.

The test sends SIGKILL to its own worker between commit and checkpoint.
On restart the first 100,000 rows repeated. All were recognized. Repairs
replaced counts for the affected keys from unique events. The recovery
run took 5.694 seconds including processing the remaining queue. All
1,420,478 late pickups were included. Comparing all rows in both directions
found zero differences. The 15 grid, model, prediction and summary files
kept identical hashes. [Recovery evidence](evidence/recovery.json)

This is a bounded file replay. The queue computes a causal running maximum
in advance. The temporary worker database and checkpoint are discarded
after verification. No Kafka service or continuous ingestion was measured.

## A4 · Forecasts as of issue time

The complete January grid covers 782,688 zone intervals. Zero trips in a
zone can be real. The feed flag marks intervals with no arrivals citywide.
Only the first origin was flagged. It lacks pre-January history, so this
experiment cannot establish performance during an outage.

Every 15 minutes, predict cumulative pickups over the next 15, 30 and
60 minutes. The baseline uses the same window a week earlier. A pooled
Poisson LightGBM model uses zone, weekday, slot, four past buckets limited
to records visible at issue time, daily and weekly totals and the feed
flag. Trip outcomes and fares never enter the model. The day and week
counts are mature given the one-hour delay bound.

Train from January 8 and refit at midnight on January 22 and 27. Exclude
training labels whose end plus the maximum delay exceeds fit time. Test
only targets contained in each five-day period. Later origins can use new
arrivals. Reassigning zones on 995,109 records unavailable at the first
cutoff left every feature through that cutoff unchanged at all horizons.

| Horizon | Jan 22–26 weekly / model WAPE | Jan 27–31 weekly / model WAPE |
| --- | ---: | ---: |
| 15 min | 32.57% / 28.01% | 30.47% / 29.19% |
| 30 min | 26.95% / 23.44% | 24.10% / 24.36% |
| 60 min | 22.49% / 20.15% | 18.89% / 20.60% |

MAE averages absolute errors per zone and origin. WAPE divides their sum
by total observed targets and is undefined at zero volume. Longer targets
overlap. Zone rankings sum those targets, so their totals should never
be treated as distinct trips. In the [zone table](evidence/zones.csv),
zone 161 led 15-minute volume but its model MAE was 10.83 versus 10.61
for the weekly estimate. Zone 237 improved from 9.77 to 8.66.

The strongest pooled gain was at 15 minutes. Keep the weekly comparator
and evaluate more months before choosing a model for the longer horizons.
[Full metrics](evidence/metrics.json) include per-fold MAE and WAPE in
weekly, LightGBM order. A second training run reproduced every output byte.
