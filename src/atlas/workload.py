"""Deterministic synthetic dispatch traffic, streamed directly into Parquet."""

import argparse
import json
import resource
import time
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from atlas.batch import ROOT, SEED, digest, publish
from atlas.jobs.lake import connect

DELAYS = {
    "uniform": "floor(u*3601)",
    "exponential": "least(86400,floor(-600*ln(1-u)))",
    "tail": "least(86400,floor(60/sqrt(1-u)))",
    "zone": "floor(u*300)+case when zone_id=42 then 3600 else 0 end",
    "outage": "case when pickup_s%86400 between 3600 and 7199 then 7200-pickup_s%86400 else floor(u*120) end",
}


def generate(
    count: int,
    seed: int = SEED,
    delay: str = "uniform",
    duplicates: int = 2,
    invalid: int = 1,
    skew: int = 25,
    root: Path = ROOT,
):
    if (
        count < 1
        or not 0 <= seed < 2**31
        or any(not 0 <= p <= 100 for p in (duplicates, invalid, skew))
    ):
        raise ValueError("Invalid workload controls")
    config = {
        "count": count,
        "seed": seed,
        "delay": delay,
        "duplicates": duplicates,
        "invalid": invalid,
        "skew": skew,
        "version": 1,
        "duckdb": duckdb.__version__,
    }
    base = root / "workloads"
    base.mkdir(exist_ok=True, parents=True)
    start = time.monotonic()
    with TemporaryDirectory(dir=base) as tmp, connect() as db:
        stage = Path(tmp)
        path = stage / "trips.parquet"
        db.execute("SET threads=1")
        db.execute("SET preserve_insertion_order=true")
        db.execute(f"""COPY (
        WITH ids AS (
          SELECT i AS delivery_id,case when i%2=1 and hash(i,{seed},1)%100<{duplicates} then i-1 else i end AS booking_id
          FROM range({count}) t(i)
        ), trips AS (
          SELECT *, hash(booking_id,{seed},2)%100000 AS customer_id,
          hash(booking_id,{seed},3)%10000 AS driver_id,
          case when hash(booking_id,{seed},4)%100<{invalid} then 0
               when hash(booking_id,{seed},5)%100<{skew} then 42
               else hash(booking_id,{seed},6)%263+1 end::INTEGER AS zone_id,
          1704067200+booking_id//10 AS pickup_s,
          (hash(booking_id,{seed},7)%1000000)/1000000.0 AS u
          FROM ids
        )
        SELECT * EXCLUDE(u), driver_id AS vehicle_id,
          pickup_s+({DELAYS[delay]})::BIGINT AS available_s,
          pickup_s+60+(hash(booking_id,{seed},8)%3600)::BIGINT AS dropoff_s,
          ((hash(booking_id,{seed},9)%10000+250)/100)::DECIMAL(8,2) AS fare
        FROM trips) TO '{path}' (FORMAT PARQUET)""")
        total, dupes, bad, late = db.execute(
            """SELECT count(*),count(*) FILTER(delivery_id<>booking_id),
            count(*) FILTER(zone_id=0 AND delivery_id=booking_id), count(*) FILTER(available_s-pickup_s>1800)
            FROM read_parquet(?)""",
            [str(path)],
        ).fetchone()
        db.execute(f"""COPY (SELECT zone_id,pickup_s-pickup_s%900 AS window_s,count(*) AS pickups
          FROM '{path}' WHERE zone_id>0 AND delivery_id=booking_id GROUP BY ALL ORDER BY 1,2)
          TO '{stage}/expected.parquet' (FORMAT PARQUET)""")
        good = db.execute(
            f"SELECT coalesce(sum(pickups),0) FROM '{stage}/expected.parquet'"
        ).fetchone()[0]
        if total != count or good + bad + dupes != count:
            raise ValueError("Counts differ")
        key = digest(path)
        report = {
            "config": config,
            "valid": good,
            "invalid": bad,
            "duplicates": dupes,
            "delayed_over_30m": late,
            "sha256": key,
            "expected_hash": digest(stage / "expected.parquet"),
            "duration_s": time.monotonic() - start,
            "peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "created_utc": datetime.now(UTC).isoformat(),
        }
        publish(stage / "manifest.json", report)
        dest = base / key
        if dest.exists():
            if (
                digest(dest / path.name) != key
                or digest(dest / "expected.parquet") != report["expected_hash"]
            ):
                raise ValueError("Cached workload damaged")
        else:
            stage.rename(dest)
        return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=SEED)
    parser.add_argument("--delay", choices=DELAYS, default="uniform")
    parser.add_argument(
        "--duplicates",
        type=int,
        default=2,
        help="Percent of odd positions repeating the previous booking",
    )
    parser.add_argument("--invalid", type=int, default=1)
    parser.add_argument("--skew", type=int, default=25)
    print(json.dumps(generate(**vars(parser.parse_args()))))
