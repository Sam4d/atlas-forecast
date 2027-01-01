# Original January experiment and optional platform

This page preserves the earlier simulated-delay study. For the default board, the two-year comparison and current limitations, see the [Atlas overview](README.md).

How many pickups will a zone see in the next 15 minutes when recent trips are still missing from the feed? Atlas replays **2,952,580 New York City pickups** with simulated reporting delays. Across two January test periods, LightGBM reduced 15-minute forecast error from **31.53% to 28.59%** against a weekly baseline.

[Architecture](#architecture) · [Results](#results) · [Run locally](#run-locally) · [Design FAQ](#design-faq) · [Roadmap](#roadmap)

## Atlas 2.0 local platform

[Operator guide](docs/platform.md) · [Audit](docs/audit/current-architecture.md) · [Phase tracker](docs/audit/engineering-roadmap.md) · [New evidence](docs/evidence/platform/)

The original January experiment below is still reproducible. The local platform now supports monthly backfills, registered file datasets, Kafka recovery, PostgreSQL change capture, Flink replay, dbt, Airflow and a read-only API. After an intentional crash on a **one-million-event** run, the consumer handled 5,000 redeliveries. [PostgreSQL](docs/evidence/platform/drills.json) and [Flink](docs/evidence/platform/flink.json) matched the independent batch counts for all 73,646 windows.

To try this on synthetic data, run the following from the project root with Docker Compose available.

```bash
make platform verify
make monitor-up
./atlas stream drill --fixture --events 996
make cdc
make stream-down
```

For the integrated live-month test run `make platform engines` followed by `make platform-demo`. See [the console preview](docs/evidence/platform/console.png) and [the API instructions](docs/platform.md#warehouse-and-serving).

## The gap

A trip starts at 09:05. The feed delivers it at 09:23. A historical report can count the pickup in the 09:00 window. A forecast issued at 09:15 could never have seen it. Training on the corrected history without tracking arrival times gives the model an unfair advantage.

| Question | What to inspect |
| --- | --- |
| What did the forecaster know at 09:15? | Trace the [delayed trip](docs/A1.md#trace-a-late-trip) through the feature grid. |
| Can a worker restart change the totals? | Check the [recovery drill](docs/results.md#a3--crash-and-repair) against the batch counts. |
| Where does last week's count work better? | Compare the [zone errors](docs/evidence/zones.csv) at each horizon. |

## Architecture

![One path counts trips by pickup time. The other builds forecasts using only records received by the issue time.](docs/architecture.svg)

1. **Validate the source.** The [batch loader](src/atlas/batch.py) checks the Parquet schema, resolves New York timestamps and quarantines invalid trips. The file hash and original row position identify each event. A revised file replaces the active snapshot.
2. **Build the historical counts.** The [partition job](src/atlas/jobs/lake.py) compacts daily files by pickup month. DuckDB and local PySpark run the [same SQL](sql/counts.sql) over the same files. A separate [Iceberg check](src/atlas/jobs/iceberg.py) reads the published counts back.
3. **Repair late windows.** The [file queue](streaming/queue.sql) orders events by simulated arrival. The [consumer](src/atlas/replay.py) sends pickups more than 30 minutes behind the latest observed pickup to a repair table. Recomputing affected windows from unique trips makes repeated repairs safe.
4. **Forecast each zone.** The [backtest](src/atlas/forecast.py) builds a complete grid for 263 zones. Each forecast uses the arrivals visible at issue time, calendar features and historical counts. The weekly baseline predicts the same interval one week earlier.

## How it works

The [fixture](fixtures/cases.csv) places trips on both sides of a 15-minute boundary. The first four rows illustrate why two counts for the same window can both be correct.

| Time in UTC | What happens | Pickups known for 09:00–09:15 |
| --- | --- | ---: |
| 09:00 | First pickup arrives | 1 |
| 09:14:59 | Second pickup arrives | 2 |
| 09:15 | The forecast is saved. A pickup exactly at 09:15 belongs to the next window. | 2 |
| 09:23 | The 09:05 pickup arrives and updates historical reporting | 3 |

The saved forecast still reflects two known pickups. Reassigning zones on **995,109 records** unavailable at the first training cutoff left all earlier features unchanged.

## Results

The [January 2024 NYC TLC file](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) contained 2,964,624 yellow taxi trips. The [audit](docs/A1.md#january-2024-live-audit) accounts for 12,026 quarantined rows and 18 accepted pickups outside January. The trip records are real. A seeded simulation assigns arrival delays of up to one hour.

### Forecast accuracy

Each forecast predicts total pickups over the next interval. Mean absolute error (MAE) measures the average miss in pickups per zone and forecast. Weighted absolute percentage error (WAPE) divides total absolute error by total observed pickups across the forecast targets. Lower is better for both.

| Horizon | Weekly MAE | LightGBM MAE | Weekly WAPE | LightGBM WAPE |
| --- | ---: | ---: | ---: | ---: |
| 15 minutes | 1.242 | 1.126 | 31.53% | **28.59%** |
| 30 minutes | 2.012 | 1.882 | 25.55% | **23.89%** |
| 60 minutes | 3.266 | 3.211 | 20.72% | **20.37%** |

The largest gain came at 15 minutes. During January 27–31, the weekly baseline won at 30 and 60 minutes. The [two test periods](docs/results.md#a4--forecasts-as-of-issue-time) show why the pooled result alone is a poor guide to choosing a model.

### Query performance and recovery

Both engines returned identical sorted results for **199,572 zone windows**. Timings include collecting the rows into Python. Each warm median covers three trials on an Intel i3-8100 with two compute threads.

| Local engine | First query | Warm median |
| --- | ---: | ---: |
| [DuckDB](docs/evidence/duckdb.json) | 124 ms | **117 ms** |
| [PySpark](docs/evidence/spark.json) | 3,844 ms | 1,119 ms |

The recovery test killed the worker after it committed 100,000 records and before it saved its offset. The restarted worker recognized every repeat, processed the remaining queue and repaired 1,420,478 late arrivals in **5.69 seconds**. [All counts matched](docs/evidence/recovery.json) and all 15 saved forecast files retained their original hashes.

## Run locally

Use Linux x86-64 with Python 3.14, venv, timezone data and Make. Allow at least 3 GiB of available memory and 10 GiB of free disk.

```bash
git clone https://github.com/Sam4d/atlas-forecast.git
cd atlas-forecast
make setup
make verify
make demo
```

The 1,000-row demo and tests run offline after setup. To reproduce the January experiment, download the month once and run the stages sequentially.

```bash
make engines
make live
make pipeline
```

Open `artifacts/atlas.html` to explore all 263 zones. Spark requires local socket access. The [Java check](src/atlas/jobs/java.py) looks for a full JDK 21 with the vector module and downloads a checksum-verified Temurin build into `artifacts/` if needed. To skip Spark and Iceberg, run `make live` after setup, then `make audit bench forecast replay report`.

## Verify and stop

```bash
make test
make audit
make replay
```

The audit checks the cached source and both output hashes. Replay starts a temporary worker and checks its recovery against batch counts. Each command exits on completion. No background services need to be stopped.

## Design FAQ

**Why use both DuckDB and Spark?**

DuckDB had the lower warm median for this one-month workload, so it runs the local pipeline. Spark provides an independent check on the aggregation. This benchmark says little about larger workloads across multiple machines.

**Can two identical trips be legitimate?**

Yes. Two passengers can start trips at the same time in the same zone for the same fare. Source row positions keep both trips distinct while allowing the consumer to recognize a repeated delivery.

**Does a zero mean nobody needed a ride?**

A zero means there were no recorded pickups in that interval. Unserved requests are invisible. The feed flag identifies intervals with no arrivals citywide, which is only a rough indicator of an outage.

## Roadmap

1. **Test more months.** January and February 2024 have passed locally. Measure how the longer horizons perform across holidays, seasonal changes and daylight-saving transitions.
2. **Vary the delays.** Compare the uniform simulation with bursts, outages and zone-specific reporting patterns.
3. **Extend recovery testing.** Extend the single-partition Kafka tests to multi-broker failover and concurrent consumers.

[Data contract and audit](docs/A1.md) · [Experiment report](docs/results.md) · [Forecast metrics](docs/evidence/metrics.json) · [Locked environment](requirements-lock.txt)
