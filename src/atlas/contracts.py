"""Version 1 taxi event envelope. All times are UTC epoch seconds."""

import json
import re


def envelope(run, snapshot, row):
    index, zone, pickup, arrival = row
    return {
        "event_id": f"{snapshot.split('-')[0]}:{index}",
        "event_type": "trip.completed",
        "schema_version": 1,
        "source": "nyc_yellow",
        "event_time": pickup,
        "ingestion_time": arrival,
        "correlation_id": run,
        "source_snapshot": snapshot,
        "payload": {"zone_id": zone},
    }


def decode(raw, run):
    e = json.loads(raw)
    if (
        not isinstance(e, dict)
        or e.get("correlation_id") != run
        or e.get("event_type") != "trip.completed"
        or e.get("source") != "nyc_yellow"
        or type(e.get("schema_version")) is not int
        or e["schema_version"] != 1
    ):
        raise ValueError("envelope")
    event_id = e["event_id"]
    zone, pickup, arrival = (
        e["payload"]["zone_id"],
        e["event_time"],
        e["ingestion_time"],
    )
    if (
        not isinstance(event_id, str)
        or not re.fullmatch(r"[a-f0-9]{64}:[1-9][0-9]{0,18}", event_id)
        or not isinstance(e["source_snapshot"], str)
        or e["source_snapshot"].split("-")[0] != event_id.split(":")[0]
    ):
        raise ValueError("identity")
    if (
        any(type(v) is not int for v in (zone, pickup, arrival))
        or not 1 <= zone <= 263
        or not 0 <= pickup <= arrival < 2**63
    ):
        raise ValueError("payload")
    return event_id, zone, pickup, arrival
