"""A file queue with durable writes and an intentionally separate checkpoint."""

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from atlas.batch import digest, publish
from atlas.config import settings
from atlas.jobs.lake import connect, prepare, relation

SIZE = settings.replay_size
QUEUE = (
    Path("streaming/queue.sql")
    .read_text()
    .format(month=settings.month, lateness=settings.lateness_s)
)


def consume(work, crash=False):
    checkpoint = work / "offset.json"
    offset = json.loads(checkpoint.read_text())["offset"] if checkpoint.exists() else 0
    with connect() as db:
        db.execute(f"ATTACH '{work}/state.db' AS durable")
        db.execute("USE durable")
        db.execute("""CREATE TABLE IF NOT EXISTS seen(
            id BIGINT PRIMARY KEY, zone_id INTEGER, window_s BIGINT, late BOOLEAN)""")
        db.execute("""CREATE TABLE IF NOT EXISTS counts(
            zone_id INTEGER, window_s BIGINT, pickups BIGINT, PRIMARY KEY(zone_id,window_s))""")
        db.execute("CREATE TABLE IF NOT EXISTS repairs AS FROM seen LIMIT 0")
        db.execute(f"CREATE VIEW IF NOT EXISTS queue AS FROM '{work}/queue.parquet'")
        total = db.execute("SELECT count(*) FROM queue").fetchone()[0]
        duplicates = 0
        while offset < total:
            end = min(offset + SIZE, total)
            db.execute("BEGIN")
            db.execute(f"""CREATE OR REPLACE TEMP TABLE fresh AS
                SELECT q.id,q.zone_id,q.window_s,q.late FROM queue q ANTI JOIN seen USING(id)
                WHERE seq > {offset} AND seq <= {end}
                QUALIFY row_number() OVER(PARTITION BY q.id ORDER BY seq)=1""")
            duplicates += (
                end - offset - db.execute("SELECT count(*) FROM fresh").fetchone()[0]
            )
            db.execute("INSERT INTO seen FROM fresh")
            db.execute("INSERT INTO repairs FROM fresh WHERE late")
            db.execute("""INSERT INTO counts SELECT zone_id,window_s,count(*) FROM fresh
                WHERE NOT late GROUP BY ALL ON CONFLICT(zone_id,window_s)
                DO UPDATE SET pickups=counts.pickups+excluded.pickups""")
            db.execute("COMMIT")
            if crash:
                # Force recovery from the committed WAL before the offset advances.
                os.kill(os.getpid(), signal.SIGKILL)
            publish(checkpoint, {"offset": end})
            offset = end
        # Recompute affected windows, so a second repair cannot increment twice.
        db.execute("""INSERT OR REPLACE INTO counts
            SELECT zone_id,window_s,count(*) FROM seen SEMI JOIN repairs
            USING(zone_id,window_s) GROUP BY ALL""")
        late = db.execute("SELECT count(*) FROM repairs").fetchone()[0]
        return {"processed": total, "duplicates": duplicates, "late": late}


def exercise(root, trips):
    with TemporaryDirectory(dir=root) as name:
        work = Path(name).resolve()
        with connect() as db:
            db.execute(f"CREATE VIEW trips AS FROM {trips}")
            db.execute(
                f"COPY ({QUEUE}) TO '{work}/queue.parquet' (FORMAT parquet,ROW_GROUP_SIZE 16384)"
            )
        worker = subprocess.run(
            [sys.executable, "-m", "atlas.replay", str(work)], check=False
        )
        if worker.returncode != -signal.SIGKILL or (work / "offset.json").exists():
            raise RuntimeError("Expected a killed worker before checkpoint")
        start = time.perf_counter()
        report = consume(work)
        report["recovery_s"] = time.perf_counter() - start
        if report["duplicates"] != min(SIZE, report["processed"]):
            raise ValueError("Committed batch was not recovered")
        with connect() as db:
            db.execute(f"ATTACH '{work}/state.db' AS recovered (READ_ONLY)")
            db.execute(f"CREATE VIEW truth AS FROM '{root}/truth.parquet'")
            delta = db.execute("""SELECT count(*) FROM ((FROM recovered.counts EXCEPT ALL FROM truth)
                UNION ALL (FROM truth EXCEPT ALL FROM recovered.counts))""").fetchone()[
                0
            ]
            if delta:
                raise ValueError(f"{delta} differences from batch")
            db.execute(
                f"COPY recovered.counts TO '{root}/corrected.parquet' (FORMAT parquet)"
            )
        report["different_rows"] = delta
        publish(root / "recovery.json", report)
        return report


if __name__ == "__main__":
    if len(sys.argv) > 1:
        consume(Path(sys.argv[1]), crash=True)
    else:
        root = prepare()

        def forecasts():
            return {p: digest(p) for p in root.glob("forecast-*/*") if p.is_file()}

        before = forecasts()
        report = exercise(root, relation(root))
        if forecasts() != before:
            raise ValueError("Forecast snapshot changed during repair")
        report["unchanged_forecast_files"] = len(before)
        publish(root / "recovery.json", report)
        print(report)
