"""Restart at partition boundaries. Publish complete snapshots under a writer lock."""

import fcntl
import json
import random
import re
import tempfile
import time
import uuid
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from urllib.error import HTTPError, URLError

import pyarrow.csv as pc
import pyarrow.json as pj
import pyarrow.parquet as pq

from atlas import batch
from atlas.config import Settings, settings


def months(start: str, end: str):
    Settings(month=start)
    Settings(month=end)
    if start > end:
        raise ValueError("Reversed month range")
    while start <= end:
        yield start
        start = Settings(month=start).bounds(UTC)[1].strftime("%Y-%m")


@contextmanager
def execution(base):
    base.mkdir(parents=True, exist_ok=True)
    history = base / "runs"
    history.mkdir(exist_ok=True)
    with (base / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        pointer = base / "manifest.json"
        previous = json.loads(pointer.read_text()) if pointer.exists() else {}
        start = time.monotonic()
        record = {
            "run_id": uuid.uuid4().hex,
            "parent_snapshot": previous.get("snapshot"),
            "started_utc": datetime.now(UTC).isoformat(),
            "status": "running",
            "schema_version": 1,
        }
        path = history / (record["run_id"] + ".json")
        batch.publish(path, record)
        try:
            yield record, previous
        except BaseException as exc:
            record.update(status="failed", error=str(exc))
            raise
        else:
            record.setdefault("result", "published")
            record["status"] = "success"
        finally:
            record.update(
                duration_s=time.monotonic() - start,
                completed_utc=datetime.now(UTC).isoformat(),
            )
            batch.publish(path, record)
            print(json.dumps(record, sort_keys=True), flush=True)


def verify(base, manifest):
    for name, expected in manifest["outputs"].items():
        if batch.digest(base / manifest["snapshot"] / name) != expected:
            raise ValueError(f"Damaged snapshot {name}")


def fetch():
    for i in range(settings.retries + 1):
        try:
            return batch.download()
        except (URLError, TimeoutError) as exc:
            if i == settings.retries or (
                isinstance(exc, HTTPError)
                and exc.code < 500
                and exc.code not in (408, 429)
            ):
                raise
            time.sleep(random.uniform(0, min(30, 2**i)))
    raise RuntimeError("Download failed")


def monthly(refresh=False):
    base = batch.ROOT / "yellow" / settings.month
    with execution(base) as (run, old):
        run.update(dataset="yellow", partition=settings.month, url=batch.CONFIG["url"])
        if old and not refresh:
            verify(base, old)
            run.update(old, result="cached")
            return
        raw = fetch()
        run.update(size=raw.stat().st_size, input_hash=batch.digest(raw))
        if old and run["input_hash"] == old["input_hash"]:
            verify(base, old)
            run.update(old, result="unchanged")
            return
        run.update(batch.ingest(raw, live=True))


def registry(name):
    if not re.fullmatch("[a-z][a-z0-9_]{0,62}", name):
        raise ValueError("Invalid dataset name")
    return batch.ROOT / "registry" / (name + ".json")


@contextmanager
def reader(path):
    with path.open("rb") as f:
        if path.suffix == ".parquet":
            parquet = pq.ParquetFile(f)
            yield parquet.schema_arrow, parquet.iter_batches(settings.batch_size)
        else:
            if path.suffix == ".csv":
                stream = pc.open_csv(f)
            elif path.suffix == ".jsonl":
                stream = pj.open_json(f)
            else:
                raise ValueError("Expected CSV, JSONL or Parquet")
            yield stream.schema, iter(stream)


def schema_fields(schema):
    if not schema.names or len(set(schema.names)) != len(schema):
        raise ValueError("Missing or duplicate fields")
    return [[col.name, str(col.type)] for col in schema]


def register(name, path, owner):
    dest = registry(name)
    dest.parent.mkdir(parents=True, exist_ok=True)
    with reader(path) as (schema, _):
        contract = {
            "dataset": name,
            "source": str(path.resolve()),
            "schema": schema_fields(schema),
            "owner": owner,
            "version": 1,
        }
    if dest.exists() and json.loads(dest.read_text()) != contract:
        raise ValueError("Contract exists, register a new version under a new name")
    batch.publish(dest, contract)
    return contract


def ingest_registered(name):
    contract = json.loads(registry(name).read_text())
    path = Path(contract["source"])
    base = batch.ROOT / "bronze" / name
    with execution(base) as (run, old):
        run.update(contract)
        sha = batch.digest(path)
        run.update(input_hash=sha, size=path.stat().st_size)
        if old.get("input_hash") == sha:
            verify(base, old)
            run.update(
                result="cached",
                snapshot=old["snapshot"],
                outputs=old["outputs"],
                accepted=old["accepted"],
            )
            return
        with (
            tempfile.TemporaryDirectory(dir=base) as tmp,
            reader(path) as (schema, batches),
        ):
            if schema_fields(schema) != contract["schema"]:
                raise ValueError("Schema drift")
            out = Path(tmp) / "rows.parquet"
            total = 0
            with pq.ParquetWriter(out, schema) as writer:
                for block in batches:
                    writer.write_batch(block)
                    total += block.num_rows
            if batch.digest(path) != sha or pq.read_metadata(out).num_rows != total:
                raise ValueError("Source changed or output count differs")
            outputs = {out.name: batch.digest(out)}
            manifest = dict(
                **contract,
                input_hash=sha,
                outputs=outputs,
                accepted=total,
                snapshot=sha,
            )
            if (base / sha).exists():
                verify(base, manifest)
            else:
                Path(tmp).rename(base / sha)
            batch.publish(base / "manifest.json", manifest)
            run.update(manifest)
