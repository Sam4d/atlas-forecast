import io
import json
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from atlas import batch as b


class BatchTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=".")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.path = self.root / "input.parquet"
        b.fixture(self.path)
        self.base = self.root / "yellow_fixture" / "2024-01"
        self.first = b.ingest(self.path, self.root)

    def active(self):
        return json.loads((self.base / "manifest.json").read_text())

    def rows(self, name="events"):
        path = self.base / self.active()["snapshot"] / (name + ".parquet")
        with pq.ParquetFile(path) as source:
            return source.read(use_threads=False).to_pylist()

    def test_reconcile(self):
        self.assertEqual(self.active(), self.first)
        self.assertEqual(self.first["source_count"], 1000)
        self.assertEqual(self.first["accepted"], 996)
        self.assertEqual(self.first["quarantined"], 4)
        errors = self.rows("quarantine")
        self.assertEqual(
            [(r["row_number"], r["reason"]) for r in errors],
            [(6, "zone"), (7, "ordering"), (8, "ambiguous"), (9, "nonexistent")],
        )
        ids = [r["row_number"] for r in self.rows() + errors]
        self.assertEqual(sorted(ids), list(range(1, 1001)))

    def test_replay_and_identical_trips(self):
        self.assertEqual(b.ingest(self.path, self.root), self.first)
        self.assertEqual(len(list(self.base.glob("*/events.parquet"))), 1)
        rows = self.rows()
        self.assertEqual(len({r["event_id"] for r in rows}), 996)
        self.assertEqual(rows[2]["pickup_local"], rows[4]["pickup_local"])
        self.assertNotEqual(rows[2]["event_id"], rows[4]["event_id"])
        self.assertEqual(rows[9]["event_id"], b.digest(self.path) + ":14")
        self.assertEqual(rows[0]["fare_cents"], 1001)

    def test_wrong_type_preserves_previous_snapshot(self):
        schema = b.SOURCE.set(2, pa.field(b.ZONE, pa.string()))
        pq.write_table(schema.empty_table(), self.path)
        with self.assertRaisesRegex(TypeError, b.ZONE):
            b.ingest(self.path, self.root)
        self.assertEqual(self.active(), self.first)
        self.assertEqual(len(self.rows()), 996)

    def test_revised_month(self):
        with pq.ParquetFile(self.path) as source:
            revised = source.read(use_threads=False).slice(0, 2)
        pq.write_table(revised, self.path)
        result = b.ingest(self.path, self.root)
        self.assertNotEqual(result["input_hash"], self.first["input_hash"])
        self.assertEqual(self.active(), result)
        self.assertEqual(len(self.rows()), 2)
        self.assertEqual(self.rows()[0]["source_version"], b.digest(self.path))

    def test_bucket(self):
        rows = self.rows()[:3]

        # Count distinct source identities per left-closed UTC interval.
        def counts(records):
            return [
                len(
                    {
                        r["event_id"]
                        for r in records
                        if r["pickup_utc"].hour == 9
                        and r["pickup_utc"].minute // 15 == i
                    }
                )
                for i in (0, 1)
            ]

        self.assertEqual(counts(rows), [2, 1])
        self.assertEqual(counts(rows + [rows[1]]), [2, 1])

    def test_availability(self):
        rows = self.rows()[:4]
        origin = datetime(2024, 1, 1, 9, 15, tzinfo=UTC)
        arrival = origin.replace(minute=23)
        self.assertEqual(rows[3]["available_utc"], arrival)

        def known(at):
            return tuple(
                r["row_number"]
                for r in rows
                if origin.replace(minute=0) <= r["pickup_utc"] < origin
                and r["available_utc"] <= at
            )

        snapshot = known(origin)
        self.assertEqual(known(arrival), (1, 2, 4))
        self.assertEqual(snapshot, (1, 2))

    @patch.object(b, "check_capacity", return_value=None)
    def test_download_offline(self, capacity):
        with patch.object(
            b, "urlopen", return_value=io.BytesIO(self.path.read_bytes())
        ) as get:
            saved = b.download(self.root / "raw")
        get.assert_called_once_with(b.CONFIG["url"], timeout=b.settings.timeout_s)
        self.assertEqual(saved.stem, b.digest(self.path))
        result = b.ingest(saved, self.root, live=True)
        capacity.assert_called()
        self.assertEqual(result["url"], b.CONFIG["url"])
        self.assertEqual(self.active(), self.first)

    def test_handoff(self):
        run = json.loads((self.root / "run.json").read_text())
        self.assertEqual(run["row_count"], len(self.rows()))
        self.assertEqual(run["input_hash"], self.first["input_hash"])
        self.assertEqual(datetime.fromisoformat(run["completed_utc"]).tzinfo, UTC)
        self.assertIsNone(run["null_rate"])
        self.assertEqual(run["status"], "success")
