"""A1. Publish one complete snapshot per dataset and source month."""

import argparse
import csv
import hashlib
import json
import math
import random
import shutil
import tempfile
import time
import uuid
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from atlas.config import DEFAULT, settings

CONFIG = settings.source
NY = ZoneInfo(CONFIG["timezone"])
SEED = CONFIG["seed"]
ROOT = Path(settings.root)
PICK, DROP = "tpep_pickup_datetime", "tpep_dropoff_datetime"
ZONE, FARE = "PULocationID", "fare_amount"
LOCAL = pa.timestamp("us")
SOURCE = pa.schema(
    [(PICK, LOCAL), (DROP, LOCAL), (ZONE, pa.int32()), (FARE, pa.float64())]
)
INSTANT = pa.timestamp("us", tz="UTC")
EVENT = pa.schema(
    [
        ("event_id", pa.string()),
        ("file_hash", pa.string()),
        ("row_number", pa.int64()),
        ("pickup_utc", INSTANT),
        ("available_utc", INSTANT),
        ("zone_id", pa.int32()),
        ("fare_cents", pa.int64()),
        ("source_version", pa.string()),
        ("pickup_local", LOCAL),
        ("dropoff_local", LOCAL),
        ("dropoff_utc", INSTANT),
    ]
)
REJECT = pa.schema([("row_number", pa.int64()), ("reason", pa.string())])


class InvalidTrip(ValueError):
    """Only known data errors belong in quarantine."""


def check_capacity():
    """Apply the local machine limits before processing a full month on Linux."""
    info = Path("/proc/meminfo").read_text().splitlines()
    available = next(
        int(line.split()[1]) for line in info if line.startswith("MemAvailable:")
    )
    if available < 3 * 1024**2 or shutil.disk_usage(".").free < 10 * 1024**3:
        raise SystemExit(
            "Live run paused. Need 3 GiB available RAM and 10 GiB free disk."
        )


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def publish(path, value):
    # Readers see either the previous complete JSON document or the new one.
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as tmp:
        json.dump(value, tmp, indent=2, sort_keys=True)
        tmp.write("\n")
    Path(tmp.name).replace(path)


def fixture(path):
    rng = random.Random(SEED)
    with open("fixtures/cases.csv") as stream:
        rows = [
            {
                PICK: datetime.fromisoformat(r[PICK]),
                DROP: datetime.fromisoformat(r[DROP]),
                ZONE: int(r[ZONE]),
                FARE: float(r[FARE]),
            }
            for r in csv.DictReader(stream)
        ]
    while len(rows) < 1000:
        start = datetime(2024, 1, 2) + timedelta(seconds=rng.randrange(29 * 86400))
        rows.append(
            {
                PICK: start,
                DROP: start + timedelta(minutes=rng.randint(1, 60)),
                ZONE: rng.randint(1, 263),
                FARE: rng.randint(300, 8000) / 100,
            }
        )
    pq.write_table(pa.Table.from_pylist(rows, schema=SOURCE), path)


def utc(local):
    # Both folds round-trip in an overlap. Neither does during a spring gap.
    first = local.replace(tzinfo=NY, fold=0)
    second = local.replace(tzinfo=NY, fold=1)
    if first.utcoffset() != second.utcoffset():
        back = first.astimezone(UTC).astimezone(NY).replace(tzinfo=None)
        raise InvalidTrip("ambiguous" if back == local else "nonexistent")
    return first.astimezone(UTC)


def validate(schema):
    for name in SOURCE.names:
        if schema.names.count(name) != 1:
            raise TypeError(f"Missing or duplicate column {name}")
        kind = schema.field(name).type
        if name in (PICK, DROP):
            valid = (
                pa.types.is_timestamp(kind)
                and kind.tz is None
                and kind.unit in ("ms", "us")
            )
        elif name == ZONE:
            valid = pa.types.is_integer(kind)
        else:
            valid = pa.types.is_floating(kind)
        if not valid:
            raise TypeError(f"Unexpected type for {name}: {kind}")


def event(row, index, sha, delay):
    if None in row.values():
        raise InvalidTrip("missing")
    if not 1 <= row[ZONE] <= 263:
        raise InvalidTrip("zone")
    pickup, dropoff = utc(row[PICK]), utc(row[DROP])
    if dropoff < pickup:
        raise InvalidTrip("ordering")
    if not math.isfinite(row[FARE]) or abs(row[FARE]) >= 9e16:
        raise InvalidTrip("fare")
    cents = (Decimal(str(row[FARE])) * 100).to_integral_value(rounding=ROUND_HALF_UP)
    return {
        "event_id": f"{sha}:{index}",
        "file_hash": sha,
        "row_number": index,
        "pickup_utc": pickup,
        "available_utc": pickup + timedelta(seconds=delay),
        "zone_id": row[ZONE],
        "fare_cents": int(cents),
        "source_version": sha,
        "pickup_local": row[PICK],
        "dropoff_local": row[DROP],
        "dropoff_utc": dropoff,
    }


def ingest(path, root=ROOT, live=False):
    started = time.perf_counter()
    dataset = CONFIG["dataset"] if live else "yellow_fixture"
    month = CONFIG["partition"] if live else DEFAULT["partition"]
    base = root / dataset / month
    base.mkdir(parents=True, exist_ok=True)
    sha = digest(path)
    rng = random.Random(SEED)
    accepted = rejected = index = 0
    with pq.ParquetFile(path) as source, tempfile.TemporaryDirectory(dir=base) as temp:
        schema = source.schema_arrow
        validate(schema)
        stage = Path(temp)
        with (
            pq.ParquetWriter(stage / "events.parquet", EVENT) as good,
            pq.ParquetWriter(stage / "quarantine.parquet", REJECT) as bad,
        ):
            for batch in source.iter_batches(
                settings.batch_size if live else 16384,
                columns=SOURCE.names,
                use_threads=False,
            ):
                if live:
                    check_capacity()
                events, errors = [], []
                for row in batch.to_pylist():
                    # Allocate identity and simulated delay before filtering.
                    index += 1
                    delay = rng.randrange(3601)
                    if not live and index <= 4:
                        delay = (0, 0, 0, 1080)[index - 1]
                    try:
                        events.append(event(row, index, sha, delay))
                    except InvalidTrip as exc:
                        errors.append({"row_number": index, "reason": str(exc)})
                if events:
                    good.write_table(pa.Table.from_pylist(events, schema=EVENT))
                if errors:
                    bad.write_table(pa.Table.from_pylist(errors, schema=REJECT))
                accepted += len(events)
                rejected += len(errors)
        if accepted + rejected != source.metadata.num_rows or digest(path) != sha:
            raise RuntimeError("Source changed or row reconciliation failed")
        hashes = {p.name: digest(p) for p in sorted(stage.iterdir())}
        version = hashlib.sha256(
            json.dumps(hashes, sort_keys=True).encode()
        ).hexdigest()
        target = base / f"{sha}-{version}"
        if target.exists():
            if any(digest(target / name) != h for name, h in hashes.items()):
                raise RuntimeError("Snapshot damaged")
        else:
            stage.rename(target)
        manifest = {
            "dataset": dataset,
            "partition": month,
            "input_hash": sha,
            "seed": SEED,
            "synthetic_arrival": True,
            "timezone": CONFIG["timezone"],
            "url": CONFIG["url"] if live else "fixtures/cases.csv",
            "schema": [[f.name, str(f.type)] for f in schema],
            "source_count": index,
            "accepted": accepted,
            "quarantined": rejected,
            "snapshot": target.name,
            "outputs": hashes,
        }
        # Only this pointer selects active data. Never glob historical snapshots.
        publish(base / "manifest.json", manifest)
    fields = sorted((f.name, str(f.type), f.nullable) for f in EVENT)
    run = {
        "schema_version": 1,
        "run_id": str(uuid.uuid4()),
        "dataset": dataset,
        "partition": month,
        "completed_utc": datetime.now(UTC).isoformat(),
        "status": "success",
        "row_count": accepted,
        "null_rate": None,
        "schema_hash": hashlib.sha256(json.dumps(fields).encode()).hexdigest(),
        "input_hash": sha,
    }
    publish(root / "run.json", run)
    print(
        f"{dataset}: {index} source, {accepted} accepted, {rejected} quarantined "
        f"in {time.perf_counter() - started:.3f}s"
    )
    return manifest


def demo(root):
    root.mkdir(parents=True, exist_ok=True)
    path = root / "fixture.parquet"
    fixture(path)
    result = ingest(path, root)
    run = json.loads((root / "run.json").read_text())
    return result, {
        k: v for k, v in run.items() if k not in ("run_id", "completed_utc")
    }


def download(raw=Path("data/raw")):
    raw.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=raw) as temp:
        path = Path(temp) / "month.parquet"
        with (
            urlopen(CONFIG["url"], timeout=settings.timeout_s) as response,
            path.open("wb") as out,
        ):
            shutil.copyfileobj(response, out)
        with pq.ParquetFile(path) as source:
            validate(source.schema_arrow)
        dest = raw / (digest(path) + ".parquet")
        if not dest.exists():
            path.rename(dest)
        elif digest(dest) != digest(path):
            raise RuntimeError("Cached input damaged")
        return dest


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("task", choices=["demo", "verify", "live"])
    task = parser.parse_args().task
    if task == "live":
        check_capacity()
        try:
            ingest(download(), live=True)
        except URLError as exc:
            raise SystemExit(
                f"TLC download failed for {CONFIG['url']} ({exc.reason})"
            ) from exc
    elif task == "verify":
        with tempfile.TemporaryDirectory(dir=".") as tmp:
            if demo(Path(tmp) / "first") != demo(Path(tmp) / "second"):
                raise SystemExit("Outputs differ")
        print("Verified matching manifests, Parquet hashes and normalized handoffs")
    else:
        demo(ROOT)
