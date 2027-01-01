# Atlas · Where should dispatch look next?

A dispatcher can watch ten areas at a time. **Which ten New York City zones are likely to have the most activity in the next 15 minutes?** Atlas saves a ranked list before the window opens, checks it when the window closes and keeps late corrections separate.

[Results and method](docs/decision-study.md) · [Run and troubleshoot](docs/dispatch.md) · [Feature audit](docs/feature-audit.md) · [Evidence files](docs/evidence/dispatch/) · [Optional platform](docs/platform.md)

## Try it locally

From the repository root on Linux with Python 3.14, venv, Make and internet access, run

```sh
make now
```

Open [the local board](http://127.0.0.1:8765). Allow a few minutes for distinct reports. Leave the process running through the next quarter hour and another 18 minutes to see a score. Stop with Ctrl+C. The command creates a small environment with NumPy and Shapely. SQLite stores observations and decisions on disk.

![Atlas during the live demonstration, showing ten zones, forecast ranges and the age of the latest report](docs/evidence/dispatch/board.png)

### What is live?

* **Public board** — [Citi Bike](https://citibikenyc.com/system-data) reports available bikes. Atlas counts decreases between station reports and groups them into NYC taxi zones. A truck removing bikes can look like riders leaving. Simultaneous returns can hide departures. The board measures changes in availability.
* **Taxi board** — `make now SOURCE=taxi` waits for [operator pickup batches](docs/dispatch.md#operator-input). Atlas records arrival times locally. The two sources have separate histories. No operator feed was available for this demonstration.
* **Historical taxi test** — [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) releases trip files roughly two months later. They provide pickup and drop-off times. The study assumes a trip becomes visible at drop-off. Actual dispatch reporting delays remain unknown.

## Did the ranked list help?

In 2025 the ten zones chosen by Atlas contained **18,890,755 of 48,515,516** scored yellow taxi pickups. Watching the same ten busy areas all month covered 16,681,983. Averaging four matching weeks covered 18,803,230. The improvement over that stronger comparison was **87,525 pickups across the year**, or 0.18 percentage points. These are pickups that already happened. The test cannot establish extra rides, shorter waits or higher earnings.

| 15-minute method | 2024 count error ↓ | 2025 count error ↓ | 2025 pickups in chosen zones ↑ |
|---|---:|---:|---:|
| Ten busiest zones for the month, chosen in advance | 66.68% | 65.85% | 34.38% |
| Recent completed pickups | 39.19% | 39.68% | 37.55% |
| Same time last week | 34.86% | 35.73% | 37.95% |
| Four matching weeks | 29.62% | 30.59% | 38.76% |
| **Four weeks adjusted for recent activity** | **26.88%** | **27.70%** | **38.94%** |
| LightGBM | 29.50% | 29.48% | **39.05%** |

Count error is the sum of absolute misses across all zones divided by actual pickups. Lower is better. LightGBM ranked zones slightly better. We shipped the simpler adjustment because it estimated counts more accurately and runs without a model server. Its 2025 holiday error climbed to **42.29%**. The [full comparison](docs/decision-study.md) covers 731 days, longer horizons, uncertainty and where the approach loses.

## Verify it yourself

| Command | What to check |
|---|---|
| `make check-results` | Recalculate six methods across 731 days for each horizon from the committed daily files. Python only, works offline. |
| `make proof` | Repeat those checks and simulate a three-hour outage. Deliver 10,000 late pickups twice. Check that each counts once and the saved forecast is unchanged. |
| `make review` | Replay locally recorded station arrivals at their original receipt times in a temporary database. Use `SOURCE=taxi` for operator data. |
| `make study` | Download 27 public monthly files including warm-up, rebuild the historical test and write results to `artifacts/decision/`. Allow several GB of disk. |
| `make setup verify` | Run unit tests and verify the small input fixture. |
| `make platform dev lint api-test` | Check formatting, selected types and authenticated API behavior. |

In the [live pilot](docs/dispatch.md#live-pilot) Atlas saved a forecast 30 seconds before the window opened. Its ten zones accounted for 142 of 999 observed bike inventory decreases. This single cold start demonstrates the workflow. The [outage drill](docs/evidence/dispatch/outage.json) is deliberately synthetic. GitHub Actions runs the small reproducible checks. Full downloads and the live feed stay outside CI.

## When would we need more infrastructure?

One process can handle the public board. The [original experiment](EXPERIMENT.md) compares DuckDB and Spark and documents the January simulation. The [optional platform](docs/platform.md) tests Kafka recovery, PostgreSQL changes, Flink, Spark, Iceberg, dbt, Airflow and monitoring. Terraform and Kubernetes examples are separate. None starts with the board.

The [audit](docs/feature-audit.md) explains what a team can use today, the costs of each addition and the evidence needed before recommending driver movements.
