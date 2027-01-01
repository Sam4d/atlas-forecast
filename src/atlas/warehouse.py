"""Pin one validated source and independent reference for a dbt build."""

import os
import subprocess
import tempfile
from pathlib import Path

import duckdb

from atlas.batch import ROOT
from atlas.config import settings
from atlas.jobs.lake import prepare, source
from atlas.quality import validate


def build():
    lake = prepare()
    validate(lake)
    events, current = source()
    if lake != current:
        raise RuntimeError("Input changed during preparation")
    env = dict(
        os.environ,
        ATLAS_EVENTS=str(events.resolve()),
        ATLAS_TRUTH=str((lake / "truth.parquet").resolve()),
        ATLAS_MONTH=settings.month,
        ATLAS_SNAPSHOT=lake.name,
        ATLAS_WAREHOUSE=str((ROOT / "warehouse.duckdb").resolve()),
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
    )
    subprocess.run(
        [
            "artifacts/dbt-env/bin/dbt",
            "build",
            "--project-dir",
            "dbt",
            "--profiles-dir",
            "dbt",
        ],
        env=env,
        check=True,
    )

    # Read-only clients use a complete export. The dbt writer holds an exclusive file lock.
    with (
        tempfile.TemporaryDirectory(dir=ROOT) as tmp,
        duckdb.connect(env["ATLAS_WAREHOUSE"], read_only=True) as db,
    ):
        path = Path(tmp) / "demand.parquet"
        db.execute(
            "COPY (FROM fact_zone_demand WHERE source_month=? ORDER BY zone_id,window_s) TO ? (FORMAT PARQUET)",
            [settings.month, str(path)],
        )
        path.replace(lake / "demand.parquet")


if __name__ == "__main__":
    build()
