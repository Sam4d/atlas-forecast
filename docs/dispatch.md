# Operating the 15-minute board

[Overview](../README.md) · [Historical test](decision-study.md) · [Code](../src/atlas/dispatch.py) · [Failure tests](../tests/test_dispatch.py)

## Start and inspect

Run `make now` from the repository root. The first run installs two pinned packages in `artifacts/live-env`. Use Linux, Python 3.14 with venv, Make, a system time zone database and an accurate system clock. No account or API key is needed. Set `PORT=8766` to change the local port.

```sh
curl -fsS http://127.0.0.1:8765/v1/dispatch | python3 -m json.tool
```

The page refreshes every ten seconds. The server binds to loopback. Anyone with local access can read the aggregate results. Keep this board off the public internet. The separate [FastAPI service](platform.md) exposes an authenticated GET at `/v1/dispatch?source=bike` or `?source=taxi` when it can read the same database.

The scheduler runs while the process is up. It reads the public [station feed](https://gbfs.citibikenyc.com/gbfs/gbfs.json) at most once a minute, waiting longer when the feed requests it. On launch it makes a decision as soon as there is enough history. Normally it locks the next full quarter during the minute before it opens. For example a forecast saved at 13:59:30 covers 14:00 up to but excluding 14:15. The stored times are UTC seconds. The page uses New York time. The live list includes up to ten positive estimates. It omits zero estimates to avoid recommending arbitrary zones during quiet periods. The board displays the next decision when available, otherwise the current one.

Restart the same command after a stop. SQLite preserves history in `artifacts/decision/dispatch.sqlite`. A unique source and start time, a final clock check under a write lock and triggers preventing edits and deletes protect issued decisions. A local database owner can still change the database. This is an application audit trail, without an external timestamp authority.

## What counts as an observation?

The [Citi Bike feed](https://citibikenyc.com/system-data) uses the [public bike availability standard](https://www.gbfs.org/get-started/). The collector keeps the first local receipt of each publication in `feed/`. It compares active renting stations across consecutive editions. A change from seven available bikes to five contributes two decreases at the newer station report time. An increase contributes zero. Station and publication gaps over three minutes are skipped. Feed coverage checks publications, so a single silent station can still undercount. Truck movements, broken bikes and offsetting returns matter.

Delay here measures elapsed time from the station report to this machine receiving the response. It includes polling. The board shows up to 10,000 recent change records from the last hour. One change can represent several bikes. The [zone file](../configs/zones.json) comes from the [TLC boundary download](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip). Stations outside the polygons are ignored. Station positions refresh daily. Rebuild boundaries with [zone_map.py](../scripts/zone_map.py) using pyshp, pyproj and Shapely. Review [Citi Bike's terms](https://citibikenyc.com/data-sharing-policy) before reuse. Keep raw editions local.

## Operator input

Run `make now SOURCE=taxi`. An authorized producer should write complete UTF-8 JSON files to a temporary filename on the same disk and atomically rename each into `artifacts/decision/inbox/` with a unique name ending in `.json`. Send a heartbeat every minute even with no pickups. This example shows the format using historical timestamps. It would be stale today.

```json
{"published": 1735732800, "pickups": [{"id": "example-01", "zone": 42, "event_s": 1735732760}]}
```

| Field | Meaning and checks |
|---|---|
| published | Positive integer UTC seconds when the operator published the batch. Cannot be later than receipt. |
| pickups | A list, possibly empty. File limit 8,000,000 bytes. Split larger backlogs. |
| id | Stable opaque trip identifier, 1 to 128 characters. Keep names, device IDs and coordinates out. |
| zone | Integer NYC taxi zone from 1 through 263. |
| event_s | Positive UTC pickup second, at or before publication. Delays may exceed one hour. |

Atlas timestamps receipt when it reads the batch. Upstream timestamps cannot override it. Reading includes local queue delay. Identical retries count once. A reused ID with a different zone or time rolls back the entire batch. Check `accepted/`, `rejected/` and the console. Correct rejected records upstream. Keep one writer per source. Protect the directory, budget disk and define retention with the operator before using sensitive data. No automatic deletion or backup is configured.

## What happens when something breaks?

| Situation | Behavior and operator action |
|---|---|
| No observations yet | Wait for two reports at least a minute apart. Check network access, permissions, heartbeat and system clock. |
| Less than a week of history | Scale the recent observed rate to 15 minutes. Watch for large errors from short samples. |
| Matching weeks available | Average up to four covered local weekday and time matches. Compare the recent hour with what had arrived at equivalent earlier cutoffs. Add one quarter of that difference and floor at zero. |
| Latest publication over 180 seconds old or missing | Warn on the board. For new decisions use prior matching weeks, then complete earlier quarters from about six hours of history. With no usable evidence, withhold the list. Already saved decisions stay fixed. |
| Gap over three minutes in a target window | Mark it unscorable. A heartbeat promises feed availability. It cannot prove every trip arrived. |
| Slow arrivals | At close plus three minutes freeze the first score using receipts by that deadline. The board also shows the latest revised total. Late events can help future decisions. |
| Range seems too wide | Before learning from errors the radius is twice the square root of estimate plus one. After 96 covered scores, learn a separate multiplier per zone from the 90th percentile of scaled misses over up to 28 days. Round outward. Coverage is empirical. |
| Seasonal average starts winning | Once per UTC day, after at least 96 scored windows, refresh ranges. With 96 paired examples, switch to the weekly mean when its sum of absolute misses is no larger. Check the selected method and fit timestamp. |

## Recheck the history

`make observe` performs a single cycle and attempts a decision immediately. It may lock the next quarter early. `make review` copies the original events and heartbeats into a temporary database and simulates decisions one minute before each quarter, respecting receipt times and refitting only on earlier scores. Use `make review SOURCE=taxi` after collecting operator batches. Retrospective runs can differ from actual scheduler times. They never modify saved decisions.

To recompute a frozen outcome from your own ledger, run the following after a score is available. Pass `--start` with an integer UTC quarter to select a specific window.

```sh
PYTHONPATH=src artifacts/live-env/bin/python -m atlas.review --source bike
```

## Live pilot

On January 1, 2027, Atlas saved a [public station forecast](evidence/dispatch/live.json) at **13:59:30.296 New York time** for 14:00–14:15. At 14:18:00.561 the scheduler recorded 999 units of observed inventory decrease, with **142 in the ten selected zones** (14.21%). It had estimated 817.56 across the city. The average absolute miss was 3.10 per zone. Only 201 of 263 rough ranges contained the observation.

Three feed editions spanning 131 seconds were available at issue. This was a cold start. The forecast was recalculated from those receipts and matched every zone. Across 1,062 station change records received between window start and the scoring deadline, median delay was 81.48 seconds, the 95th percentile was 122.88 seconds and the maximum was 139.51 seconds. This receipt sample includes changes from outside the target window. Several units can change in a single record.

The collector and board were restarted during the pilot. The stored forecast survived. The [screenshot](evidence/dispatch/board.png) shows it while the window was open. Run `make check-results` to verify time ordering, ranking, counts, error and range coverage from published zone totals. Raw station reports remain local. This one observation demonstrates collection, persistence and scoring. It is too short to assess the daily fitting schedule or establish an advantage for operational use.
