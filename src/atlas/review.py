"""Review pre-issued decisions, or replay raw receipts without changing the live ledger."""

import argparse
import json
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

import numpy as np

from atlas.dispatch import (
    ROOT,
    STEP,
    counts,
    evaluate_prediction,
    issue,
    open_db,
    retrain,
    settle,
)


def replay(source_db, db, source):
    """Use an empty scratch ledger. Every feature query respects the simulated clock."""
    with db:
        for table, cols in (("events", 6), ("polls", 3)):
            rows = source_db.execute(f"SELECT * FROM {table} WHERE source=?", (source,))
            marks = ",".join("?" for _ in range(cols))
            db.executemany(f"INSERT INTO {table} VALUES ({marks})", rows)
    first, last = db.execute(
        "SELECT min(received),max(received) FROM polls WHERE source=?", (source,)
    ).fetchone()
    if first is None:
        return {"eligible": 0, "issued": 0, "scored": 0}
    eligible = issued = 0
    for start in range(
        (int(first + 60) // STEP + 1) * STEP, int(last) - STEP - 180 + 1, STEP
    ):
        eligible += 1
        stamp = start - 60
        settle(db, source, stamp)
        retrain(db, source, stamp)
        if issue(db, source, lambda stamp=stamp: stamp):
            issued += 1
    settle(db, source, last)
    summary = {
        "eligible": eligible,
        "issued": issued,
        "scored": 0,
        "total": 0,
        "captured": 0,
        "absolute_error": 0,
        "fits": db.execute("SELECT count(*) FROM models").fetchone()[0],
    }
    for (body,) in db.execute("SELECT body FROM outcomes"):
        result = json.loads(body)
        if result["complete"]:
            summary["scored"] += 1
            for key in ("total", "captured"):
                summary[key] += result[key]
            summary["absolute_error"] += result["error"]
    return summary


def report(db, source, start=None):
    row = db.execute(
        """SELECT d.body,o.scored,o.body FROM decisions d JOIN outcomes o USING(source,start)
        WHERE d.source=? AND (? IS NULL OR d.start=?) ORDER BY d.start DESC LIMIT 1""",
        (source, start, start),
    ).fetchone()
    if not row:
        raise ValueError("No settled decision for this selection")
    decision, scored, result = json.loads(row[0]), row[1], json.loads(row[2])
    deadline = result["deadline"]
    if (
        not decision["cutoff"]
        <= decision["issued"]
        < decision["start"]
        < decision["end"]
        < deadline
        <= scored
    ):
        raise ValueError("Decision timestamps are inconsistent")
    if result["complete"]:
        actual = counts(db, source, decision["start"], decision["end"], deadline)
        if any(
            result[k] != v for k, v in evaluate_prediction(decision, actual).items()
        ):
            raise ValueError("Receipt replay disagrees with frozen outcome")
    delays = [
        r[0]
        for r in db.execute(
            "SELECT received-event_s FROM events WHERE source=? AND received BETWEEN ? AND ?",
            (source, decision["start"], deadline),
        )
    ]
    return {
        "decision": decision,
        "scored": scored,
        "result": result,
        "changes_received": len(delays),
        "delay_seconds_p50_p95_max": np.quantile(delays, [0.5, 0.95, 1])
        .round(2)
        .tolist()
        if delays
        else None,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["bike", "taxi"], default="bike")
    parser.add_argument("--start", type=int)
    parser.add_argument("--replay", action="store_true")
    args = parser.parse_args()
    path = (ROOT / "dispatch.sqlite").resolve().as_uri()
    with closing(sqlite3.connect(path + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        if args.replay:
            with (
                tempfile.TemporaryDirectory() as folder,
                closing(open_db(Path(folder))) as scratch,
            ):
                data = {
                    "kind": "retrospective receipt replay",
                    "source": args.source,
                    **replay(db, scratch, args.source),
                }
        else:
            data = report(db, args.source, args.start)
        print(json.dumps(data, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
