# Atlas 2.0 delivery order

Each phase requires implementation, failure tests and evidence. A listed phase is planned scope, not a completion claim.

- 0 — Existing repository audit
- 1 — Core software engineering and architecture
- 2 — Multi-source data ingestion framework
- 3 — Synthetic workload generation
- 4 — Apache Kafka and event-driven architecture
- 5 — PostgreSQL and Change Data Capture
- 6 — Data contracts and schema management
- 7 — Apache Flink and stateful stream processing
- 8 — Modern data lakehouse
- 9 — Distributed Apache Spark engineering
- 10 — Data warehousing and dbt
- 11 — Workflow orchestration
- 12 — Data quality and reconciliation engine
- 13 — Observability and site reliability engineering
- 14 — Data governance and lineage
- 15 — Data serving and backend engineering
- 16 — Machine learning infrastructure and MLOps
- 17 — Testing engineering
- 18 — Chaos engineering and disaster recovery
- 19 — Docker, CI/CD and release engineering
- 20 — Terraform and AWS infrastructure
- 21 — Kubernetes
- 22 — Atlas Console and self-service platform
- 23 — Advanced engineering extensions
- 24 — Benchmarking and engineering research
- 25 — Documentation and portfolio presentation

## Verification and remaining work

The phase numbers above describe the full target. The first local release covers the ten priorities at the end of the shared plan. It does not pass every acceptance criterion for all 26 phases.

| Phases | Verified locally | Remaining scope |
| --- | --- | --- |
| 0–1 | [Baseline](performance-baseline.md), config precedence, CLI and fixture regression | Broader typing, error taxonomy, secret providers and configurable processing windows |
| 2–3 | January and February backfills, local schema discovery, revisions, deterministic workloads through 10 million rows | REST and object-store adapters, additional reference feeds, richer linked entities and traffic distributions |
| 4–5 | [Crash drills](../evidence/platform/drills.json), [overlap](../evidence/platform/overlap.json), Kafka offsets, PostgreSQL, [CDC and outbox](../evidence/platform/cdc.json) | Multi-broker durability, multi-partition fan-out, rebalances, prolonged outages, slot loss and historical resnapshot tests |
| 6–7 | Event validation, schema drift rejection, dead-letter table and [bounded Flink aggregates](../evidence/platform/flink.json) | Compatibility registry, unbounded Flink state lifecycle, late side outputs, session and sliding windows, external restore |
| 8–9 | Local Iceberg snapshot readback, partition pruning and [Spark](../evidence/platform/spark.json) | Remote catalog, object storage, concurrent writers, compaction maintenance, distributed Spark and skew experiments |
| 10–12 | dbt zone and fare models, Airflow DAG tests, source and aggregate reconciliation | More dimensions, SCD history, scheduler failure drills, freshness and distribution monitoring |
| 13–15 | [Prometheus alert](../evidence/platform/prometheus.json), Grafana, manifest lineage, authenticated read API | Tracing, on-call routing, policy enforcement, multiple roles, writes, caching and load tests |
| 16–19 | February model backtest, forecast hash checks, restart tests, local containers and a CI workflow | Experiment registry, drift, deployment controls, disaster recovery and remote CI execution |
| 20–21 | [Terraform guard tests and Kubernetes validation](../../infrastructure/README.md) | AWS compute, networking, remote state, pricing and approved infrastructure lifecycle tests |
| 22–25 | [Read-only console](../evidence/platform/console.png), benchmark artifacts, [operator guide](../platform.md) | Self-service writes, advanced extensions, controlled distributed benchmarks and complete engineering documentation |

The next reliability experiment will split traffic by zone across partitions, explicitly define watermark scope, and compare rebalanced output with the existing single-partition reference before changing the default.
