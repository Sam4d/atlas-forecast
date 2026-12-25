"""Publish verified 15-minute counts to a local Iceberg table."""

import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog

from atlas.jobs.lake import prepare


def snapshot(root):
    folder = (root / "iceberg").resolve()
    folder.mkdir(exist_ok=True)
    catalog = SqlCatalog(
        "atlas", uri=f"sqlite:///{folder}/catalog.db", warehouse=folder.as_uri()
    )
    catalog.create_namespace_if_not_exists("taxi")
    truth = pq.ParquetFile(root / "truth.parquet").read(use_threads=False)
    name = "taxi.counts"
    table = catalog.create_table_if_not_exists(name, schema=truth.schema)
    if table.current_snapshot() is None:
        table.append(truth, snapshot_properties={"atlas.source": root.name})
    sid = table.current_snapshot().snapshot_id
    order = [("zone_id", "ascending"), ("window_s", "ascending")]
    if not table.scan(snapshot_id=sid).to_arrow().sort_by(order).equals(truth):
        raise ValueError("Iceberg snapshot differs from Parquet")
    print(f"Verified Iceberg snapshot {sid}, {len(truth)} groups")


if __name__ == "__main__":
    snapshot(prepare())
