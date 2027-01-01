# Atlas 2.0 local operator guide

This is an incremental implementation of the [shared plan](audit/engineering-roadmap.md). All measurements below are single-host experiments. The original [January evidence](results.md) remains separate.

## Choose a workload

Run commands from the checkout on Linux with Python 3.14. Reserve at least 10 GiB of free disk for live work, plus space for Docker images. Run Spark, Flink and training sequentially on a small machine. The Compose profiles bind published ports to loopback. Run them only on a trusted workstation. Kafka and Kafka Connect use plaintext locally.

| Goal | Commands | Dependencies |
| --- | --- | --- |
| Offline fixture | `make setup verify` | Python and the six core pins |
| Platform tools | `make platform dev lint api-test` | Python, network on first install |
| Local streaming | `make stream-up` | Docker Compose, one Kafka KRaft broker and PostgreSQL |
| Dashboards | `make monitor-up` | Streaming, exporter, Prometheus and Grafana |
| Booking lifecycle | `make cdc` | Streaming plus Debezium |
| Local warehouse | `make engines`, then `make warehouse` after ingestion | dbt uses an isolated environment |
| Stop local services | `make stream-down` | Leaves volumes, run evidence and local credentials intact |

The first startup generates an ignored password file with owner-only permissions. Keep it with the volumes. The local PostgreSQL admin and Grafana admin use this development secret. Connect holds a separate replication credential in its internal configuration. Keep all three off public networks. Do not mount the entire artifacts tree in a serving container.

## Run the combined demonstration

```bash
make platform engines
make platform-demo
```

The combined target starts the monitored stack, registers the local boundaries CSV, ingests the selected TLC month, checks the lake and Iceberg, builds dbt models, trains forecasts, runs file recovery and starts a Kafka crash drill at a target of 1,000 events per second. It requires a real Prometheus backlog alert, a cleared alert, a zero lag sample and matching Flink output. Keep the monitoring profile running for the duration. The last line gives the [demonstration JSON](evidence/platform/demonstration.json) path. Run `make cdc` for the separate booking lifecycle and `make stream-down` to stop the local services.

## Backfill and refresh

```bash
./atlas doctor
ATLAS_CONFIG=configs/local.yaml ./atlas validate
./atlas ingest --start 2024-01 --end 2024-02
ATLAS_MONTH=2024-02 make audit lake quality
ATLAS_MONTH=2024-02 make compare iceberg forecast replay report warehouse
./atlas status
```

Each child process selects one validated calendar month. The default comes from data/manifest.json. YAML values inherit built-in settings. Environment variables prefixed with ATLAS_ override individual keys, such as ATLAS_ROOT, ATLAS_WORKERS and ATLAS_BATCH_SIZE. ATLAS_DSN_ENV names the variable containing the PostgreSQL DSN. Never put a password in YAML. The local Compose drills assume their default addresses.

A per-partition lock serializes incremental ingestion. Each run records status, parent snapshot and metadata under the partition's runs directory. Repeating the date range verifies existing outputs and skips the download. Add `--refresh` to re-fetch the source and detect revisions. Failed partitions can be retried by repeating the command. A killed process may leave a running entry. Inspect the active manifest before retrying. `make live` remains the original unconditional download path. Avoid concurrent use of legacy writers and scheduled jobs. The global run.json and atlas.html always describe the last writer.

Monthly truth excludes pickups outside that source month. The forecast calendar derives the local weekday and quarter-hour from UTC instants. Daily and weekly lags are elapsed 24-hour and 168-hour offsets, so the wall-clock slot can shift across DST. The taxi contract keeps 15-minute windows, 263 zones and a one-hour maximum simulated delay. The offline fixture remains pinned to the original January cases.

```bash
./atlas dataset register boundaries fixtures/cases.csv --owner transportation
./atlas ingest boundaries
./atlas dataset list
make workload EVENTS=100000
```

Registration infers an ordered schema from local CSV, JSON Lines or Parquet. The generic loader preserves every row, including equal business values. A parse error or incompatible schema rejects the snapshot and leaves the prior pointer intact. Only the TLC adapter quarantines individual trips. Register a new dataset name for an incompatible version. Checksum-addressed outputs live under artifacts/bronze. Synthetic dispatch files live under artifacts/workloads. The duplicate control is a percentage of odd delivery positions. The expected count excludes duplicates, then invalid zones. Use `.venv/bin/python -m atlas.workload --help` with PYTHONPATH=src for distribution controls.

## Crash, recover and verify

```bash
make monitor-up
./atlas stream drill --fixture --events 996
make drill EVENTS=1000000 CRASH=after-db
./atlas stream drill --events 20000 --overlap --rate 1000
# Use the Run identifier printed by a completed drill in this local stack.
./atlas reconcile "$RUN"
make flink RUN="$RUN"
```

A live drill needs the selected month's lake. Run forecast first to test preservation of existing predictions. Each drill provisions a separate one-partition topic named atlas.trips.raw.v1.RUN, keyed by zone with a default 24-hour broker retention. The v1 JSON envelope uses integer UTC seconds and file hash plus source position. Do not change the partition count in place. The sink serializes watermark updates for the run and assumes one ordered partition. Data remains in the PostgreSQL volume after topic expiry. Kafka deletes old records according to segment policy. Run Flink while the full topic is still retained.

The producer waits for all acknowledgements and checks delivery callbacks. The consumer copies a bounded batch to a temporary relation, records malformed messages in stream_dlq and inserts unseen event IDs. Only newly inserted rows increment zone counts. Late events update historical counts immediately. The database transaction commits before Kafka offsets advance. Redelivery is expected in this gap. The unique key gives one database effect per run and event. This guarantee ends at the PostgreSQL transaction boundary.

| Failure point | What to inspect |
| --- | --- |
| before-db | PostgreSQL rolls back the batch. Kafka replays it. |
| after-db | The first transaction survives and duplicate counters rise on restart. |
| after-offset | The restarted consumer starts at the committed Kafka position. |
| Consumer unavailable | Check broker lag, then run `./atlas recover "$RUN" --stop "$N"` for the known end offset. Omit stop for continuous polling. |
| Count mismatch | Compare source.parquet, stream_events, stream_dlq and stream_counts for that run. Preserve the source. Do not advance offsets by hand. |

The parent verifies SIGKILL, sends more rows, restarts the worker and compares every aggregate against independently grouped Parquet. With --overlap the producer and restarted consumer run concurrently. The incident file records measured recovery including group assignment. Backlog and consumer uptime are different signals. [Prometheus](http://localhost:19090/alerts) evaluates positive lag for six seconds. [Grafana](http://localhost:13000/d/atlas-stream/atlas-recovery) graphs lag, deliveries, repeats, late rows and rejects for up to eight recent runs. Before the first drill the exporter lacks stream tables.

Flink SQL uses a local container, one task slot and the same retained Kafka input. COUNT DISTINCT keeps buckets open for historical corrections. A compacted upsert stream represents the latest count per key. The verification client folds those updates and compares against DuckDB. Flink checkpoints go to the container filesystem for the lifetime of this bounded job. The original memory backend failed on a 63 MB state snapshot. External savepoint restoration and continuous operation remain unverified. Elapsed Flink time includes container startup and excludes verification. It cannot be compared directly with consumer restart time.

## Change capture

`make cdc` creates the ops schema, logical publication and a dedicated replication role. The drill inserts a booking, waits for capture, cancels it and then deletes it. A trigger writes outbox records inside the source transaction. Debezium publishes ops.bookings and ops.outbox_events to separate Kafka topics. The DuckDB mirror persists envelope history by topic and offset before acknowledging each message. The active view excludes tombstones and deleted bookings. A rerun creates a fresh booking. This is a lifecycle test with a bounded mirror. The connector continues until stopped.

For diagnosis inspect `curl -fsS http://127.0.0.1:18083/connectors/atlas-bookings/status`, then check pg_replication_slots. A stalled replication slot can retain WAL. The local server caps retained slot WAL at 512 MB. Loss of the required WAL calls for a new snapshot and reconciliation.

## Warehouse and serving

The quality gate compares source positions, times, zone validity, projection and each window against a separate time_bucket query. dbt replaces a source month transactionally, tests zone relationships and reconciles totals and signed fare cents. Serving reads an atomic per-snapshot export after tests pass. Only the transportation team owns these reference models. Revenue here means the fare field before tips and tolls. It cannot establish actual payment settlement.

```bash
export ATLAS_API_TOKEN="$(openssl rand -hex 32)"
make serve
# In a shell with the same token
curl -fsS -H "Authorization: Bearer $ATLAS_API_TOKEN" 'http://127.0.0.1:18000/v1/zones/42/demand?month=2024-02&limit=2'
```

Open /docs on port 18000 for the schema. Health, readiness and request metrics are public locally. Data routes require the bearer token. The API reads published artifacts and has no write endpoints. Forecast routes expose historical backtests. They do not issue predictions for future service dates.

## Scheduling and operations

```bash
make airflow-setup
make airflow-test MONTH=2024-02
airflow/local standalone
```

Install platform and engines first. The isolated Airflow home uses SQLite, one active run and a single task at a time. The monthly schedule runs on the 15th at 06:00 New York time and selects three months earlier, with a validated manual month override. Unpause the DAG only when scheduled downloads are wanted. Logs and retry state stay under artifacts/airflow. Clear the failed task and downstream tasks for a partial rerun. Stop the standalone process with Ctrl+C. The DAG tests exercised manual runs. Continuous scheduling has not been observed over a release cycle.

## Questions to practice

- Why does the sink count inserted rows instead of counting deliveries?
- How could a worker acknowledge a record that is absent from the destination?
- Why can a zero aggregate difference hide a broken event identity?
- Which state grows with the number of distinct IDs, and how would expiration change late corrections?
- How does a revised source change the truth without changing an earlier forecast artifact?

## Console and evidence

Open [Atlas Console](http://127.0.0.1:18000/) after starting the API. Enter ATLAS_API_TOKEN in the token field. The browser retains it in page memory. Select a source month and inspect schemas, benchmark results, validation failures, forecast series and recovery runs. The [desktop capture](evidence/platform/console.png) shows the February dataset. Use the [infrastructure notes](../infrastructure/README.md) for isolated deployments.

The January 1, 2027 local verification used an i3-8100, 15 GiB reported RAM, Python 3.14.4 and seed 8100. Stack versions are pinned in the requirements files and Compose manifest. Services shared the host during testing. The timings are individual observations.

| Experiment | Observed result |
| --- | --- |
| February TLC | 3,007,526 rows, 11,101 quarantined, 14 accepted outside the month, [2,996,411 in-month pickups](evidence/platform/report.json) |
| February engine check | 192,605 groups, [DuckDB 155 ms](evidence/platform/duckdb.json) and [Spark 2,297 ms](evidence/platform/spark.json) warm medians |
| February forecasts | [15-minute WAPE](evidence/platform/metrics.json) of 32.06% weekly and 28.56% LightGBM |
| Kafka after database commit | [One million unique events](evidence/platform/drills.json), 5,000 repeats, 480,607 late rows, 70.98 seconds from restart to worker exit, no aggregate differences |
| Overlapping producer | [20,000 events](evidence/platform/overlap.json) at a target 1,000 per second, 5,000 repeats, final offset 20,000 |
| Flink | [73,646 matching groups](evidence/platform/flink.json) from the same million events, 28.01 seconds including container startup |
| Generated traffic | [10 million deliveries](evidence/platform/workloads.jsonl), 9,802,074 valid, 97,671 invalid and 100,255 duplicate, 160,432 KiB process peak RSS |

The six dbt tests and three models passed on both months and on repeated February builds. The first February Airflow DAG succeeded but emitted a SQLite connection disposal error on shutdown. Disabling pooling removed that error on the January rerun. The original database and replay evidence remains in docs/evidence. Remote CI and cloud operations have not been run.
