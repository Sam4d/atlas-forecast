"""Build a narrow, immutable projection of the A1 snapshot."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from atlas.batch import ROOT, check_capacity, digest, publish
from atlas.config import DEFAULT, settings

SQL = Path("sql/counts.sql").read_text().format(month=settings.month)


def connect():
    return duckdb.connect(
        config={
            "threads": settings.workers,
            "memory_limit": f"{settings.memory_mb}MB",
            "preserve_insertion_order": False,
        }
    )


def source():
    base = ROOT / "yellow" / settings.month
    m = json.loads((base / "manifest.json").read_text())
    path = base / m["snapshot"] / "events.parquet"
    if digest(path) != m["outputs"]["events.parquet"]:
        raise ValueError("Input checksum mismatch")
    lake = ROOT / "lake"
    if settings.month != DEFAULT["partition"]:
        lake = lake / settings.month
    return path, lake / m["snapshot"]


def relation(root):
    return f"read_parquet('{root}/compact/*/*.parquet', hive_partitioning=true)"


def stats(path):
    files = list(path.rglob("*.parquet"))
    return {"files": len(files), "bytes": sum(p.stat().st_size for p in files)}


def prepare():
    check_capacity()
    path, root = source()
    if root.exists():
        # Recheck cached artifacts before feeding them to the model or a replay.
        report = json.loads((root / "report.json").read_text())
        with connect() as db:
            db.execute(f"CREATE VIEW trips AS FROM {relation(root)}")
            plan = db.execute("EXPLAIN " + SQL).fetchone()[1]
            if report["compact"]["files"] > 1 and "Scanning Files: 1/" not in plan:
                raise ValueError("Expected monthly file pruning")
            groups, total = db.execute(
                f"SELECT count(*), sum(pickups) FROM '{root}/truth.parquet'"
            ).fetchone()
            if groups != report["groups"] or total != report["pickups"]:
                raise ValueError("Cached batch totals changed")
        return root
    root.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root.parent) as tmp, connect() as db:
        stage = Path(tmp)
        # Keep a numeric source position within this single file for replay.
        db.execute(f"""COPY (SELECT row_number, zone_id, epoch(pickup_utc)::BIGINT pickup_s,
            epoch(available_utc)::BIGINT available_s,
            strftime(pickup_local,'%Y-%m') pickup_month, day(pickup_local) pickup_day
            FROM '{path}') TO '{stage}/tiny' (FORMAT parquet, PARTITION_BY (pickup_month,pickup_day))""")
        tiny = f"read_parquet('{stage}/tiny/*/*/*.parquet', hive_partitioning=true)"
        db.execute(f"""COPY (SELECT * EXCLUDE(pickup_day) FROM {tiny} ORDER BY pickup_s,row_number)
            TO '{stage}/compact' (FORMAT parquet, PARTITION_BY (pickup_month))""")
        db.execute(f"CREATE VIEW trips AS FROM {relation(stage)}")
        diff = db.execute(f"""WITH original AS (SELECT * EXCLUDE(pickup_day) FROM {tiny})
            SELECT count(*) FROM ((FROM original EXCEPT ALL FROM trips)
            UNION ALL (FROM trips EXCEPT ALL FROM original))""").fetchone()[0]
        plan = db.execute("EXPLAIN " + SQL).fetchone()[1]
        (stage / "plan.txt").write_text(plan)
        if diff or (
            stats(stage / "compact")["files"] > 1 and "Scanning Files: 1/" not in plan
        ):
            raise ValueError(f"Compaction or pruning failed: {diff}\n{plan}")
        db.execute(f"COPY ({SQL}) TO '{stage}/truth.parquet' (FORMAT parquet)")
        groups, total = db.execute(
            f"SELECT count(*),sum(pickups) FROM '{stage}/truth.parquet'"
        ).fetchone()
        report = {
            "input_hash": root.name.split("-")[0],
            "tiny": stats(stage / "tiny"),
            "compact": stats(stage / "compact"),
            "groups": groups,
            "pickups": total,
        }
        publish(stage / "report.json", report)
        stage.rename(root)
    return root


if __name__ == "__main__":
    print((prepare() / "report.json").read_text())
