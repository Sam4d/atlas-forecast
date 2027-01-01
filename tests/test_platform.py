import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from atlas import batch
from atlas.config import Settings, load
from atlas.contracts import decode, envelope
from atlas.ingestion import ingest_registered, months, register


class ConfigTest(unittest.TestCase):
    def test_calendar(self):
        self.assertEqual(
            list(months("2023-12", "2024-02")), ["2023-12", "2024-01", "2024-02"]
        )
        for month, hours in [("2024-02", 696), ("2024-03", 743), ("2024-11", 721)]:
            first, end = Settings(month=month).bounds(ZoneInfo("America/New_York"))
            self.assertEqual(end.timestamp() - first.timestamp(), hours * 3600)
        for value in ["2024-13", "2024-1", "2024-02' OR 1=1"]:
            with self.assertRaises(ValueError):
                Settings(month=value)

    def test_environment(self):
        self.assertEqual(load({"ATLAS_WORKERS": "3"}).workers, 3)
        with self.assertRaises(ValueError):
            load({"ATLAS_BATCH_SIZE": "0"})

    def test_envelope(self):
        record = envelope("test", "a" * 64 + "-v1", (7, 42, 100, 101))
        self.assertEqual(decode(json.dumps(record), "test")[1:], (42, 100, 101))
        for bad in [
            {"schema_version": True},
            {"event_time": 102},
            {"payload": {"zone_id": 264}},
            {"event_id": "other"},
            {"correlation_id": "other"},
        ]:
            with self.assertRaises(ValueError):
                decode(json.dumps({**record, **bad}), "test")


class RegistrationTest(unittest.TestCase):
    def test_revision_and_drift(self):
        with (
            tempfile.TemporaryDirectory() as home,
            patch.object(batch, "ROOT", Path(home)),
            patch("builtins.print"),
        ):
            path = Path(home) / "zones.csv"
            path.write_text("zone,name\n1,Airport\n")
            register("zones", path, "ops")
            base = Path(home) / "bronze/zones"

            def pointer():
                return json.loads((base / "manifest.json").read_text())

            ingest_registered("zones")
            first = pointer()
            ingest_registered("zones")
            self.assertEqual(first, pointer())
            path.write_text("zone,name\n1,Airport\n2,City\n")
            ingest_registered("zones")
            second = pointer()
            self.assertEqual(second["accepted"], 2)
            self.assertTrue((base / first["snapshot"] / "rows.parquet").exists())
            path.write_text("code,name\n3,Zone\n")
            with self.assertRaises(ValueError):
                ingest_registered("zones")
            self.assertEqual(second, pointer())
            self.assertIn(
                "failed",
                [
                    json.loads(p.read_text())["status"]
                    for p in (base / "runs").glob("*.json")
                ],
            )

    def test_json_and_parquet(self):
        with (
            tempfile.TemporaryDirectory() as home,
            patch.object(batch, "ROOT", Path(home)),
            patch("builtins.print"),
        ):
            path = Path(home) / "weather.jsonl"
            path.write_text('{"temperature":10.5}\n')
            file = Path(home) / "trips.parquet"
            pq.write_table(pa.table({"id": [1, 2]}), file)
            for p in [file, path]:
                register(p.stem, p, "ops")
                ingest_registered(p.stem)
                self.assertTrue(
                    (Path(home) / "bronze" / p.stem / "manifest.json").exists()
                )


class WorkloadTest(unittest.TestCase):
    def test_duplicate_accounting(self):
        from atlas.workload import generate

        with tempfile.TemporaryDirectory() as home:
            root = Path(home)
            first = generate(100, duplicates=100, invalid=0, root=root)
            second = generate(100, duplicates=100, invalid=0, root=root)
            self.assertEqual(first["sha256"], second["sha256"])
            self.assertEqual(first["valid"], 50)
            self.assertEqual(first["duplicates"], 50)
            self.assertEqual(
                generate(100, duplicates=0, invalid=100, root=root)["valid"], 0
            )


class QualityTest(unittest.TestCase):
    def test_same_total_wrong_zone(self):
        from atlas.jobs.lake import connect
        from atlas.quality import checks

        with connect() as db:
            db.execute("""CREATE VIEW events AS SELECT 1 AS row_number,'abc:1' AS event_id,42 AS zone_id,100 AS fare_cents,
              timestamp '2024-01-01' AS pickup_local,timestamptz '2024-01-01 05:00:00+00' AS pickup_utc,
              pickup_utc AS available_utc,pickup_utc AS dropoff_utc""")
            db.execute("""CREATE VIEW trips AS SELECT row_number,zone_id,epoch(pickup_utc)::BIGINT AS pickup_s,
              pickup_s AS available_s,'2024-01' AS pickup_month FROM events""")
            db.execute(
                "CREATE TABLE truth AS SELECT zone_id,pickup_s AS window_s,1 AS pickups FROM trips"
            )
            self.assertFalse(any(checks(db, "2024-01", "abc", 1).values()))
            db.execute("UPDATE truth SET zone_id=43")
            self.assertEqual(checks(db, "2024-01", "abc", 1)["window_differences"], 2)
