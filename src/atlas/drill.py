"""Exercise the same operator transaction and scoring path with an accelerated test clock."""

import hashlib
import json
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from atlas.dispatch import DAY, STEP, counts, open_db, operator_batch, tick


def exercise(root):
    # 2025-01-06 15:00 UTC. Fixture only, no external traffic.
    start = 1736175600
    if start % STEP:
        raise ValueError("Clock must align with a quarter-hour")
    with closing(open_db(root)) as db:
        for w in range(1, 5):
            t = start - w * 7 * DAY
            for p in range(t - 3600, t + STEP + 1, 60):
                batch = {
                    "published": p,
                    "pickups": [{"id": str(p), "event_s": p, "zone": 42}],
                }
                operator_batch(db, batch, p + 1)
        operator_batch(
            db, {"published": start - 3 * 3600, "pickups": []}, start - 3 * 3600 + 1
        )
        locked = tick(db, "taxi", lambda: start - 60)
        if not locked or not locked["stale"] or locked["method"] != "weekly fallback":
            raise RuntimeError("Failed to fall back")

        def fingerprint(conn):
            body = conn.execute(
                "SELECT body FROM decisions WHERE start=?", (start,)
            ).fetchone()[0]
            return hashlib.sha256(body.encode()).hexdigest()

        before = fingerprint(db)
    # Reopen SQLite after the outage. Every delivery is duplicated.
    with closing(open_db(root)) as db:
        backlog = [
            {"id": f"late-{i}", "zone": 1 + i % 263, "event_s": start - 10800 + i}
            for i in range(10000)
        ]
        request = {"published": start, "pickups": backlog}
        operator_batch(db, request, start + 1)
        operator_batch(db, request, start + 2)
        late = int(counts(db, "taxi", start - 10800, start, start + 2).sum())
        leaked = int(counts(db, "taxi", start - 10800, start, start - 60).sum())
        if before != fingerprint(db) or late != len(backlog) or leaked:
            raise ValueError("Replay changed the decision or failed source accounting")
        for p in range(start, start + STEP + 1, 60):
            operator_batch(
                db,
                {"published": p, "pickups": [{"id": str(p), "zone": 42, "event_s": p}]},
                p + 1,
            )
        tick(db, "taxi", lambda: start + STEP + 180)
        outcome = json.loads(
            db.execute("SELECT body FROM outcomes WHERE start=?", (start,)).fetchone()[
                0
            ]
        )
        if outcome.get("captured") != 15 or before != fingerprint(db):
            raise ValueError("Boundary or decision changed")
        return {
            "kind": "synthetic operator failure test",
            "outage_seconds": 10800,
            "deliveries": 2 * len(backlog),
            "unique_backlog": late,
            "visible_before_arrival": leaked,
            "method": locked["method"],
            "forecast_before_sha256": before,
            "forecast_after_sha256": fingerprint(db),
            "target_pickups": outcome["total"],
            "captured": outcome["captured"],
        }


if __name__ == "__main__":
    with TemporaryDirectory() as folder:
        print(json.dumps(exercise(Path(folder)), indent=2))
