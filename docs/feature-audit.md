# Atlas feature and evidence audit

[Board](../README.md) · [Results](decision-study.md) · [Runbook](dispatch.md) · [Distributed tests](platform.md)

## Recommendation

Use the saved decision and its later score as the centerpiece of the demonstration. A reviewer can see exactly what the system knew, stop a feed, send duplicates and check what changed. The strongest next investment is reconciling those first scores with a trusted final operator total. That would tell a dispatcher whether a low forecast reflects quiet streets or missing reports.

The review covers the path from source to action, including optional platform work. Viability below depends on access to data and the cost of maintaining a feature. A demonstration proves only the conditions it exercised.

## What can be used today?

| Capability | Real use and evidence | Limit on use |
|---|---|---|
| Public collection and zone assignment | A bike operations analyst can monitor net inventory falls across station groups. See the [pilot](dispatch.md#live-pilot). | Hidden returns, rebalancing and changed station positions limit interpretation. |
| Operator receipt ledger | A fleet can trace a delayed order and distinguish occurrence from receipt. [Batch and time tests](../tests/test_dispatch.py) exercise invalid records, retries, long delays and clocks. | Requires a trusted local producer, consistent IDs and heartbeat completeness. |
| Forecast before outcome | A supervisor can review the list as originally issued. A late database lock causes a missed issue instead of backdating. | One host, one scheduler per source. No independent proof against a privileged database edit. |
| Weekly adjustment and ranges | A planner can judge likely volume and see uncertainty. [Two taxicab years](decision-study.md) cover six methods and three horizons. | Actual taxi receipt delays unknown. Holidays miss the range frequently. |
| Alert and fallback | Avoid interpreting a stopped feed as zero demand. [Three-hour drill](evidence/dispatch/outage.json) accepts 20,000 deliveries of 10,000 unique late pickups. | A live heartbeat can hide lost events in a single zone. |
| Scoring, receipt replay and daily refit | An analyst can distinguish first results from later corrections and repeat an evaluation with only known events. | A short public capture cannot validate weeks of learning. The 96-window threshold is a starting choice. |
| Backfills, quality and corrections | Finance can repeat a file load, reconcile totals and identify rejected rows. [Original experiment](../EXPERIMENT.md) tracks source snapshots. | Row identity in a revised file is different. Finance needs booking-level reconciliation. |
| Stream recovery and monitoring | Operators can reproduce a failure after database commit. [Incident evidence](evidence/dispatch/recovery.json) shows the backlog alert, final zero lag and agreement with batch. | Single machine. Recovery time includes local startup and varies by host. |
| SQL models, scheduling and API | Analysts have common counts, monthly jobs and protected read endpoints. [Platform guide](platform.md) gives commands. | Token access and a local test do not establish tenant isolation or production availability. |
| Deployment examples | A reviewer can inspect configuration and run validation before provisioning. | Mock tests and schema checks cannot predict production spend, upgrades or failover. |

## What to build next, in order

Effort estimates assume one engineer, available datasets and an existing runtime. Small means days, medium means weeks, large requires ongoing coordination. The success tests below are proposals.

| Priority and feature | Who benefits and how | Feasibility, cost and proof required |
|---|---|---|
| 1 · Final totals and missed reports | Operations can separate undercount from weak demand. | Medium. Obtain authoritative totals by day and zone. Compare the first score, 24-hour revision and final settlement. Inject a silent missing zone and require an alert even with fresh heartbeats. |
| 2 · Source completeness by area | A station manager can see exactly which places stopped reporting. | Small with public data. Track expected active stations and age per zone. Remove a subset, measure detection time and false alerts during planned closures. |
| 3 · Holiday and disruption rules | A shift lead can lower confidence on unusual days. | Small for calendar dates. Freeze the candidate rules before evaluating new holidays. Beat recent-only error and check coverage in the chosen ten without widening every range excessively. |
| 4 · Backups, retention and replay costs | A small fleet can recover from disk failure and limit sensitive history. | Medium. Restore an encrypted backup onto a clean host, compare decision hashes, measure lost minutes and disk per day. Test expired IDs against late duplicates before pruning. |
| 5 · Contract evolution | An integration team can change an operator schema safely. | Small. Version the input format, replay both versions, reject unknown breaking changes and report counts without exposing payloads. |
| 6 · Live comparison of candidate rules | Analysts can decide when to change the deployed rule. | Medium. Save competing lists before each window for a full seasonal cycle. Require paired coverage, count error and better selected share before promotion. Preserve rollback history. |
| 7 · Weather, concerts and closures | A planner could anticipate localized spikes. | Medium. Archive forecasts and announcements as they were published. Test each input separately against the weekly adjustment. Realized weather leaks future information. |
| 8 · Driver supply and travel time | A fleet could identify reachable shortages instead of simply busy areas. | Large. Requires idle vehicles, road time, missed requests and costs. Penalize empty miles, queueing and sending everyone to one area. Verify against a stay-put policy before any advice. |
| 9 · Measured dispatch trial | An operator can estimate whether suggestions change earnings or wait times. | Large and partner dependent. Randomize comparable shifts, measure take-up, wait, empty distance, cost and service across neighborhoods. Account for drivers crossing between groups. |
| 10 · Multi-operator hosting | Separate fleets could share infrastructure. | Large. Require authenticated ingestion, tenant separation, deletion tests, audit logs, load limits and recovery exercises before external access. |
| 11 · Distributed processing | Several downstream teams can independently replay high-volume events. | High recurring cost. Adopt only if a measured throughput or recovery target exceeds one host. Benchmark the same workload, cold start, monthly cost and maintenance time. |
| 12 · Map or conversational interface | A dispatcher could explore surrounding areas or ask about a score. | Defer until user testing shows faster accurate decisions than the ranked list. Keep answers linked to saved numbers. |

## Which tools earn their maintenance?

SQLite and a local scheduler handle one source and a small board. DuckDB scans the monthly files. The [measured query comparison](../EXPERIMENT.md#query-performance-and-recovery) favored DuckDB on this host. Keep Spark for multi-machine work that actually needs it, Iceberg for shared table history, Kafka for independent consumers and Flink for continuous stateful processing. PostgreSQL change capture makes sense when a booking database exists. dbt helps multiple teams share SQL definitions. Airflow helps coordinate dependent backfills. Terraform and Kubernetes add value when a team actually maintains repeatable environments. Each extra service needs upgrades, monitoring and recovery tests.

## Verification record

- 38 local unit tests and fixture verification, authenticated API integration, lint, formatting and the configured type check passed. The board rendered ten rows at 1,200 and 375 pixels in Chromium. The container built and its API schema included the dispatch route.
- The January audit accounted for 2,964,624 source rows. It quarantined 12,026 and excluded 18 accepted out-of-month records. Replaying 2,952,580 pickups plus 100,000 repeats left zero differing window rows and 15 forecast files unchanged. Local Spark, Iceberg and nine dbt checks ran.
- In the [20,000-event recovery run](evidence/dispatch/recovery.json), 5,000 repeated deliveries left zero differences. Recovery took 15.67 seconds. Flink matched all 1,337 groups. PostgreSQL change capture observed creation, update, deletion and the deletion marker. The February Airflow DAG test completed.
- Terraform validation and three mock tests passed. All seven Kubernetes resources passed schema checks. No public cloud deployment, running cluster failover, multi-host throughput test or real driver intervention was performed.

## Interview demonstration

[Uber's data engineering role](https://jobs.uber.com/en/jobs/304972/) emphasizes bringing external data into reusable systems. [Airbnb's senior data engineering role](https://careers.airbnb.com/positions/7640881/) connects pipelines to stakeholder needs. These examples suggest useful interview questions. No single project guarantees a job.

1. Start the board and explain what a station report can establish. Show two timestamps and one reason they differ.
2. Run `make proof`. Explain why adding a repeated batch twice cannot rewrite an old prediction. Point to the actual before and after checksums.
3. Ask which ten zones a fixed policy would have watched. Show the absolute gain over four weeks, the loss to LightGBM on ranking and the holiday weakness.
4. Explain when a local database is sufficient. Use the recovery evidence to discuss a real reason to add a queue and what it costs.
