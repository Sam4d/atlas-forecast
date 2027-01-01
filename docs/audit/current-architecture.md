# Data flow

The live loader validates local taxi times and assigns file hash plus position before filtering. An atomic manifest selects one snapshot. DuckDB projects it into compact monthly partitions. Spark checks sorted counts. Replay orders by simulated availability, commits seen IDs and counts before publishing the offset, then rebuilds late windows. LightGBM consumes as-of features independently. Iceberg reads a copy of truth back.

## Local platform additions

```mermaid
flowchart LR
  TLC[TLC monthly files] --> M[Snapshot manifest]
  Files[CSV, JSONL, Parquet] --> R[Schema registry] --> Bronze[Bronze snapshots]
  M --> L[Compact Parquet]
  L --> D[DuckDB truth]
  L --> S[Spark check]
  D --> I[Iceberg readback]
  M --> Q[Quality checks]
  D --> Q
  Q --> W[dbt warehouse]
  L --> F[Forecast snapshots]
  L --> P[Ordered producer]
  P --> K[Kafka]
  K --> PG[PostgreSQL counts]
  K --> FL[Flink upserts]
  PG --> C[Reconciliation]
  FL --> C
  D --> C
  O[Operational bookings and outbox] --> CDC[Debezium] --> KT[Kafka change topics] --> H[DuckDB history]
  W --> API[Read API and console]
  F --> API
  C --> API
  PG --> E[Exporter]
  K --> E
  E --> Prometheus --> Grafana
```

Airflow schedules the monthly batch path. The broker experiments and operational CDC drill are independently invoked. The generic registry stores inferred schemas locally. It does not provide a network schema registry.
