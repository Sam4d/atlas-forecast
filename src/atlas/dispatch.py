"""Local observation ledger and append-only next-quarter decisions."""

import json
import sqlite3
import time
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np

from atlas.observations import station_zones

LOCAL = ZoneInfo("America/New_York")
STEP = 900
DAY = 86400
ZONES = 263
ROOT = Path("artifacts/decision")
NAMES = {z: n for z, n, _ in json.loads(Path("configs/zones.json").read_text())}


def open_db(root=ROOT):
    root.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(root / "dispatch.sqlite", timeout=10)
    db.execute("pragma journal_mode=wal")
    db.executescript("""
    CREATE TABLE IF NOT EXISTS events(source TEXT,id TEXT,zone INTEGER,event_s INTEGER,received REAL,amount INTEGER,PRIMARY KEY(source,id));
    CREATE INDEX IF NOT EXISTS events_by_time ON events(source,event_s,received);
    CREATE INDEX IF NOT EXISTS events_by_receipt ON events(source,received);
    CREATE TABLE IF NOT EXISTS polls(source TEXT,published INTEGER,received REAL,PRIMARY KEY(source,published));
    CREATE TABLE IF NOT EXISTS decisions(source TEXT,start INTEGER,issued REAL,body TEXT,PRIMARY KEY(source,start));
    CREATE TABLE IF NOT EXISTS outcomes(source TEXT,start INTEGER,scored REAL,body TEXT,PRIMARY KEY(source,start));
    CREATE TRIGGER IF NOT EXISTS immutable_issue BEFORE UPDATE ON decisions
    BEGIN SELECT RAISE(ABORT,'issued forecast is immutable'); END;
    CREATE TRIGGER IF NOT EXISTS keep_issue BEFORE DELETE ON decisions
    BEGIN SELECT RAISE(ABORT,'issued forecast is immutable'); END;
    CREATE TABLE IF NOT EXISTS models(source TEXT,trained REAL,body TEXT,PRIMARY KEY(source,trained));
    """)
    return db


def import_editions(db, root=ROOT, offline=False):
    last = (
        db.execute("select max(published) from polls where source='bike'").fetchone()[0]
        or 0
    )
    files = sorted(p for p in (root / "feed").glob("*.json") if int(p.stem) > last)
    if not files:
        return
    mapping = station_zones(root, offline=offline)
    previous = {}
    if last:
        previous = {
            s: (t, n)
            for s, t, n in json.loads((root / "feed" / f"{last}.json").read_text())[
                "rows"
            ]
        }
    for file in files:
        msg = json.loads(file.read_text())
        edition, received = msg["published"], msg["received"]
        current = {s: (t, n) for s, t, n in msg["rows"] if s in mapping}
        if not current:
            raise ValueError("No mapped stations")
        events = []
        for station, (t, n) in current.items():
            if station not in previous:
                continue
            prior, old = previous[station]
            if 0 < t - prior <= 180 and edition - last <= 180 and old > n:
                events.append(
                    ("bike", f"{station}:{t}", mapping[station], t, received, old - n)
                )
        with db:
            db.executemany("INSERT OR IGNORE INTO events VALUES (?,?,?,?,?,?)", events)
            db.execute(
                "INSERT OR IGNORE INTO polls VALUES ('bike',?,?)", (edition, received)
            )
        previous = current
        last = edition


def counts(db, source, start, end, cutoff):
    vector = np.zeros(ZONES)
    for zone, amount in db.execute(
        "SELECT zone,sum(amount) FROM events WHERE source=? AND event_s>=? AND event_s<? AND received<=? GROUP BY zone",
        (source, start, end, cutoff),
    ):
        vector[zone - 1] = amount
    return vector


def coverage(db, source, start, end, cutoff):
    times = [
        r[0]
        for r in db.execute(
            "SELECT published FROM polls WHERE source=? AND published BETWEEN ? AND ? AND received<=? ORDER BY published",
            (source, start, end, cutoff),
        )
    ]
    return (
        bool(times)
        and max(b - a for a, b in zip([start] + times, times + [end])) <= 180
    )


def ranking(x):
    return [int(i + 1) for i in np.argsort(-x, kind="stable")[:10] if x[i] > 0]


def operator_batch(db, batch, received):
    """Process a heartbeat and its pickups atomically. Receipt time comes from Atlas."""
    if not isinstance(batch, dict) or set(batch) != {"published", "pickups"}:
        raise ValueError("Expected published and pickups")
    published = batch["published"]
    if (
        type(published) is not int
        or not 0 < published <= received
        or not isinstance(batch["pickups"], list)
    ):
        raise ValueError("Invalid heartbeat")
    with db:
        for row in batch["pickups"]:
            if not isinstance(row, dict) or set(row) != {"id", "zone", "event_s"}:
                raise ValueError("Expected id, zone and event_s")
            key, z, t = row["id"], row["zone"], row["event_s"]
            if (
                not isinstance(key, str)
                or not 1 <= len(key) <= 128
                or type(z) is not int
                or z not in NAMES
                or type(t) is not int
                or not 0 < t <= published
            ):
                raise ValueError("Invalid pickup")
            r = db.execute(
                "INSERT OR IGNORE INTO events VALUES ('taxi',?,?,?,?,1)",
                (key, z, t, received),
            )
            if not r.rowcount and db.execute(
                "SELECT zone,event_s FROM events WHERE source='taxi' AND id=?", (key,)
            ).fetchone() != (z, t):
                raise ValueError("Conflicting pickup identifier")
        db.execute(
            "INSERT OR IGNORE INTO polls VALUES ('taxi',?,?)", (published, received)
        )


def inbox(db, root):
    """Publishers atomically rename each complete batch into inbox/ using a unique filename."""
    folder = root / "inbox"
    folder.mkdir(exist_ok=True, parents=True)
    for p in sorted(folder.glob("*.json"))[:100]:
        dest = "accepted"
        try:
            if p.stat().st_size > 8_000_000:
                raise ValueError("Oversize batch")
            data = json.loads(p.read_bytes())
            operator_batch(db, data, time.time())
        except (ValueError, RecursionError) as err:
            print(p.name, str(err), flush=True)
            dest = "rejected"
        target = root / dest
        target.mkdir(exist_ok=True)
        p.rename(target / f"{time.time_ns()}-{p.name}")


def latest(db, source, now):
    return db.execute(
        "SELECT max(published) FROM polls WHERE source=? AND received<=?", (source, now)
    ).fetchone()[0]


def prior_week(start, weeks):
    """Match the local clock across daylight saving changes. Skip invalid or repeated times."""
    wall = datetime.fromtimestamp(start, LOCAL) - timedelta(weeks=weeks)
    if wall.utcoffset() != wall.replace(fold=1).utcoffset():
        return None
    return int(wall.timestamp())


def predictors(db, source, start, now):
    last = latest(db, source, now)
    stale = last is None or now - last > 180
    weekly = []
    matched = []
    for w in range(1, 5):
        t = prior_week(start, w)
        if t is None:
            continue
        if coverage(db, source, t, t + STEP, now):
            weekly.append(counts(db, source, t, t + STEP, now))
            cutoff = t - (start - now)
            if coverage(db, source, t - 3600, int(cutoff), cutoff):
                matched.append(counts(db, source, t - 3600, t, cutoff))
    base = np.mean(weekly, axis=0) if weekly else None
    recent = trend = None
    if not stale:
        lo = db.execute(
            "SELECT min(published) FROM polls WHERE source=? AND published>=? AND received<=?",
            (source, last - 3600, now),
        ).fetchone()[0]
        if last - lo >= 60 and coverage(db, source, lo, last, now):
            recent = counts(db, source, lo + 1, last + 1, now) * STEP / (last - lo)
        if (
            base is not None
            and len(matched) == len(weekly)
            and coverage(db, source, start - 3600, int(now), now)
        ):
            trend = np.maximum(
                0,
                base
                + (
                    counts(db, source, start - 3600, start, now)
                    - np.mean(matched, axis=0)
                )
                / 4,
            )
    if recent is None and base is None:
        # Cold-start outage. Borrow complete preceding windows only, never impute a gap as zero.
        past = [
            counts(db, source, t, t + STEP, now)
            for t in range(start - 2 * STEP, start - 26 * STEP, -STEP)
            if coverage(db, source, t, t + STEP, now)
        ]
        if past:
            base = np.mean(past, axis=0)
    return last, stale, len(weekly), base, recent, trend


def issue(db, source, clock=time.time):
    now = clock()
    start = (int(now) // STEP + 1) * STEP
    old = db.execute(
        "SELECT body FROM decisions WHERE source=? AND start=?", (source, start)
    ).fetchone()
    if old:
        return json.loads(old[0])
    last, stale, weeks, base, recent, trend = predictors(db, source, start, now)
    model = db.execute(
        "SELECT body FROM models WHERE source=? AND trained<=? ORDER BY trained DESC LIMIT 1",
        (source, now),
    ).fetchone()
    fit = json.loads(model[0]) if model else {}
    if base is None and recent is None:
        return None
    if base is None:
        prediction = recent
        method = "recent rate (cold start)"
    elif trend is None or fit.get("rule") == "weekly":
        prediction = base
        method = (
            "prior windows fallback"
            if not weeks
            else ("weekly fallback" if trend is None else "weekly mean")
        )
    else:
        prediction = trend
        method = "weekly mean + recent trend"
    calibrated = fit.get("quantile") is not None
    width = np.asarray(fit.get("quantile") if calibrated else 2) * np.sqrt(
        prediction + 1
    )
    # Serialize the final clock check with publication. A worker blocked by
    # another SQLite writer must never backdate a missed window.
    db.execute("BEGIN IMMEDIATE")
    issued = clock()
    if issued >= start:
        db.rollback()
        return None
    body = {
        "source": source,
        "start": start,
        "end": start + STEP,
        "issued": issued,
        "cutoff": now,
        "last": last,
        "stale": stale,
        "method": method,
        "weeks": weeks,
        "prediction": prediction.tolist(),
        "top": ranking(prediction),
        "lower": np.maximum(0, np.floor(prediction - width)).tolist(),
        "upper": np.ceil(prediction + width).tolist(),
        "range_method": "past errors" if calibrated else "heuristic",
        "recent": None if recent is None else recent.tolist(),
        "weekly": None if not weeks else base.tolist(),
        "trend": None if trend is None else trend.tolist(),
        "fit": fit.get("trained"),
    }
    with db:
        db.execute(
            "INSERT OR IGNORE INTO decisions VALUES(?,?,?,?)",
            (source, start, issued, json.dumps(body, allow_nan=False)),
        )
    return json.loads(
        db.execute(
            "SELECT body FROM decisions WHERE source=? AND start=?", (source, start)
        ).fetchone()[0]
    )


def evaluate_prediction(prediction, actual):
    p = np.array(prediction["prediction"])
    captured = int(actual[np.asarray(prediction["top"], dtype=int) - 1].sum())
    return {
        "total": int(actual.sum()),
        "actual": actual.tolist(),
        "captured": captured,
        "error": float(abs(actual - p).sum()),
        "inside": int(
            ((prediction["lower"] <= actual) & (actual <= prediction["upper"])).sum()
        ),
    }


def settle(db, source, now):
    """Freeze a first score three minutes after close. Later corrections stay available separately."""
    pending = db.execute(
        """SELECT d.start,d.body FROM decisions d LEFT JOIN outcomes o USING(source,start)
    WHERE d.source=? AND o.start IS NULL AND d.start+?<=? ORDER BY d.start""",
        (source, STEP + 180, now),
    ).fetchall()
    for start, body in pending:
        deadline = start + STEP + 180
        full = coverage(db, source, start, start + STEP, deadline)
        result = {"complete": full, "deadline": deadline}
        if full:
            result.update(
                evaluate_prediction(
                    json.loads(body), counts(db, source, start, start + STEP, deadline)
                )
            )
        with db:
            db.execute(
                "INSERT OR IGNORE INTO outcomes VALUES (?,?,?,?)",
                (source, start, now, json.dumps(result)),
            )


def retrain(db, source, now):
    """Once per UTC day, learn ranges and choose the simpler rule from observed forecasts."""
    if db.execute(
        "SELECT 1 FROM models WHERE source=? AND trained>=?",
        (source, int(now) // DAY * DAY),
    ).fetchone():
        return
    residuals = []
    totals = np.zeros(2)
    paired = 0
    for body, out in db.execute(
        """SELECT d.body,o.body FROM decisions d JOIN outcomes o USING(source,start)
      WHERE d.source=? AND o.scored<=? AND d.start>=? ORDER BY d.start""",
        (source, now, now - 28 * DAY),
    ):
        row = json.loads(body)
        outcome = json.loads(out)
        if not outcome["complete"]:
            continue
        y = np.asarray(outcome["actual"])
        p = np.asarray(row["prediction"])
        residuals.append(abs(y - p) / np.sqrt(p + 1))
        if row.get("trend") is not None and row["weekly"] is not None:
            totals += [abs(y - row[m]).sum() for m in ("weekly", "trend")]
            paired += 1
    if len(residuals) < 96:
        return
    rule = "weekly" if paired >= 96 and totals[0] <= totals[1] else "trend"
    fit = {
        "trained": now,
        "rule": rule,
        "samples": len(residuals),
        "paired": paired,
        "quantile": np.quantile(residuals, 0.9, axis=0, method="higher").tolist(),
    }
    with db:
        db.execute("INSERT INTO models VALUES(?,?,?)", (source, now, json.dumps(fit)))
    return fit


def dashboard(db, source, now):
    """Public view. No raw pickup IDs, station coordinates or paths."""
    last = latest(db, source, now)
    age = round(now - last) if last is not None else None
    next_start = (int(now) // STEP + 1) * STEP
    last_run = db.execute(
        "SELECT body FROM decisions WHERE source=? AND start IN (?,?) ORDER BY start DESC LIMIT 1",
        (source, next_start, next_start - STEP),
    ).fetchone()
    decision = json.loads(last_run[0]) if last_run else None
    rows = []
    if decision:
        for z in decision["top"]:
            rows.append(
                {
                    "zone": z,
                    "name": NAMES[z],
                    "estimate": round(decision["prediction"][z - 1], 2),
                    "low": int(decision["lower"][z - 1]),
                    "high": int(decision["upper"][z - 1]),
                }
            )
        decision = {
            k: decision[k]
            for k in (
                "issued",
                "start",
                "end",
                "stale",
                "weeks",
                "method",
                "range_method",
                "fit",
            )
        }
    delays = [
        r[0]
        for r in db.execute(
            "SELECT received-event_s FROM events WHERE source=? AND received<=? AND received>? ORDER BY received DESC LIMIT 10000",
            (source, now, now - 3600),
        )
    ]
    last_score = db.execute(
        "SELECT start,body FROM outcomes WHERE source=? ORDER BY start DESC LIMIT 1",
        (source,),
    ).fetchone()
    score = None
    if last_score:
        outcome = json.loads(last_score[1])
        score = {"start": last_score[0], "complete": outcome["complete"]}
        if outcome["complete"]:
            score.update(
                latest_total=int(
                    counts(db, source, last_score[0], last_score[0] + STEP, now).sum()
                ),
                total=outcome["total"],
                captured=outcome["captured"],
                mae=round(outcome["error"] / ZONES, 3),
            )
    return {
        "source": source,
        "now": now,
        "age_s": age,
        "stale": age is None or age > 180,
        "decision": decision,
        "rows": rows,
        "score": score,
        "events": len(delays),
        "p95_delay_s": round(float(np.quantile(delays, 0.95))) if delays else None,
    }


def tick(db, source, now=time.time, force=False):
    stamp = now()
    settle(db, source, stamp)
    retrain(db, source, stamp)
    # Lock the next full quarter just before its start. On first launch issue immediately when possible.
    pending = STEP - stamp % STEP
    initial = not db.execute(
        "SELECT 1 FROM decisions WHERE source=? AND start>=? LIMIT 1",
        (source, int(stamp) // STEP * STEP),
    ).fetchone()
    if force or initial or pending <= 60:
        return issue(db, source, now)
    return None
