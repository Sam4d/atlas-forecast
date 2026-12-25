"""Read-only checks for a completed live month. No network access required."""

import json
from collections import Counter
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

from atlas.batch import CONFIG, ROOT, check_capacity, digest


def audit():
    check_capacity()
    month = CONFIG["partition"]
    base = ROOT / CONFIG["dataset"] / month
    manifest = json.loads((base / "manifest.json").read_text())
    snapshot = base / manifest["snapshot"]
    raw = Path("data/raw") / (manifest["input_hash"] + ".parquet")
    if digest(raw) != manifest["input_hash"]:
        raise ValueError("Raw input checksum mismatch")
    with pq.ParquetFile(raw) as source:
        total = source.metadata.num_rows
        if total != manifest["source_count"] or not total:
            raise ValueError("Unexpected source count")

    # A byte per source row detects overlaps and omissions even if totals match.
    seen = bytearray(total)
    reasons = Counter()
    outside = 0
    start = datetime.fromisoformat(month + "-01")
    end = datetime(start.year + start.month // 12, start.month % 12 + 1, 1)
    for name, field, count in [
        ("quarantine", "reason", "quarantined"),
        ("events", "pickup_local", "accepted"),
    ]:
        path = snapshot / (name + ".parquet")
        if digest(path) != manifest["outputs"][path.name]:
            raise ValueError(f"Checksum mismatch for {name}")
        with pq.ParquetFile(path) as source:
            if source.metadata.num_rows != manifest[count]:
                raise ValueError(f"Count mismatch for {name}")
            for batch in source.iter_batches(
                16384, columns=["row_number", field], use_threads=False
            ):
                for row in batch.column(0).to_pylist():
                    if not 1 <= row <= total or seen[row - 1]:
                        raise ValueError(f"Invalid or repeated source row {row}")
                    seen[row - 1] = 1
                values = batch.column(1).to_pylist()
                if name == "quarantine":
                    reasons.update(values)
                else:
                    outside += sum(not start <= t < end for t in values)
    if 0 in seen:
        raise ValueError("Missing source rows")
    print(f"{total:,} rows accounted for exactly once. All three SHA-256 hashes match.")
    print(f"Accepted {manifest['accepted']:,}, quarantined {manifest['quarantined']:,}")
    print("Quarantine reasons", dict(reasons))
    print("Accepted pickups outside the local source month", outside)


if __name__ == "__main__":
    audit()
