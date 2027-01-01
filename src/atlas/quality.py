"""Validate a selected source against its derived Parquet datasets."""

import json
from datetime import UTC, datetime

from atlas.batch import ROOT, publish
from atlas.config import settings
from atlas.jobs.lake import connect, prepare, relation, source


class DataQualityError(ValueError):
    pass


def checks(db, month, sha, accepted):
    metrics = db.execute(
        """SELECT count(*) AS rows,
        count(*)-count(distinct row_number) AS repeated_positions,
        count(*) FILTER (WHERE event_id IS DISTINCT FROM ? || ':' || cast(row_number AS VARCHAR)) AS invalid_identity,
        count(*) FILTER (WHERE zone_id IS NULL OR zone_id NOT BETWEEN 1 AND 263 OR fare_cents IS NULL) AS invalid_values,
        count(*) FILTER (WHERE pickup_utc IS NULL OR dropoff_utc IS NULL OR available_utc IS NULL
          OR pickup_utc>dropoff_utc OR available_utc<pickup_utc
          OR available_utc>pickup_utc+INTERVAL '1 hour') AS invalid_times,
        count(*) FILTER (WHERE strftime(pickup_local,'%Y-%m')=?) AS in_month
        FROM events""",
        [sha, month],
    ).fetchone()
    rows, repeated, identity, values, times, inside = metrics
    projection = db.execute("""WITH projected AS (
      SELECT row_number,zone_id,epoch(pickup_utc)::BIGINT AS pickup_s,epoch(available_utc)::BIGINT AS available_s,
             strftime(pickup_local,'%Y-%m') AS pickup_month FROM events
    ), compact AS (SELECT row_number,zone_id,pickup_s,available_s,pickup_month FROM trips)
    SELECT count(*) FROM ((FROM projected EXCEPT ALL FROM compact) UNION ALL (FROM compact EXCEPT ALL FROM projected))""").fetchone()[
        0
    ]
    different = db.execute(
        """WITH independent AS (
       SELECT zone_id,epoch(time_bucket(interval '15 minutes',pickup_utc))::BIGINT AS window_s,count(*) AS pickups
       FROM events WHERE strftime(pickup_local,'%Y-%m')=? GROUP BY ALL)
       SELECT count(*) FROM ((FROM independent EXCEPT ALL FROM truth) UNION ALL (FROM truth EXCEPT ALL FROM independent))""",
        [month],
    ).fetchone()[0]
    return {
        "count_difference": abs(accepted - rows),
        "empty_partition": int(not inside),
        "repeated_positions": repeated,
        "invalid_identity": identity,
        "invalid_values": values,
        "invalid_times": times,
        "projection_differences": projection,
        "window_differences": different,
    }


def validate(lake):
    path, current = source()
    manifest = json.loads(
        (ROOT / "yellow" / settings.month / "manifest.json").read_text()
    )
    if current != lake or lake.name != manifest["snapshot"]:
        raise DataQualityError("Source changed during validation")
    with connect() as db:
        db.read_parquet(str(path)).create_view("events")
        db.read_parquet(str(lake / "truth.parquet")).create_view("truth")
        db.execute(f"CREATE VIEW trips AS FROM {relation(lake)}")
        failures = checks(
            db, settings.month, manifest["input_hash"], manifest["accepted"]
        )
    result = {
        "snapshot": lake.name,
        "violations": failures,
        "checked_at": datetime.now(UTC).isoformat(),
    }
    publish(lake / "quality.json", result)
    if any(failures.values()):
        raise DataQualityError(failures)
    return result


if __name__ == "__main__":
    print(validate(prepare()))
