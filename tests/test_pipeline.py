"""Exercise production SQL, crash recovery and feature cutoffs on synthetic rows."""

import tempfile
import unittest
from pathlib import Path

import numpy as np

from atlas.batch import fixture
from atlas.config import settings
from atlas.forecast import START, WEEK, features, grid, scores
from atlas.jobs.lake import SQL, connect
from atlas.replay import exercise


class ReplayTest(unittest.TestCase):
    def test_recover_fixture(self):
        with tempfile.TemporaryDirectory(dir=".") as tmp:
            root = Path(tmp)
            raw = root / "cases.parquet"
            fixture(raw)
            # The production projection must also work on a real A1 fixture snapshot.
            from atlas.batch import ingest

            m = ingest(raw, root)
            source = (
                root / "yellow_fixture" / "2024-01" / m["snapshot"] / "events.parquet"
            )
            trips = f"""(SELECT row_number,zone_id,epoch(pickup_utc)::BIGINT pickup_s,
                epoch(available_utc)::BIGINT available_s,'{settings.month}' pickup_month FROM '{source}')"""
            with connect() as db:
                db.execute(f"CREATE VIEW trips AS FROM {trips}")
                db.execute(f"COPY ({SQL}) TO '{root}/truth.parquet' (FORMAT parquet)")
                self.assertEqual(
                    db.execute(f"SELECT sum(pickups) FROM ({SQL})").fetchone()[0], 996
                )
            report = exercise(root, trips)
            self.assertEqual(report["duplicates"], min(996, settings.replay_size))
            self.assertEqual(report["different_rows"], 0)
            self.assertGreater(report["late"], 0)


class ForecastTest(unittest.TestCase):
    def test_asof(self):
        t = START + WEEK * 900
        pickup = np.array([t - 900, t - 600, t - 300, t + 1])
        arrival = np.array([t - 900, t, t + 1, t + 1])
        zones = np.ones(4, dtype=int)
        data = grid(pickup, arrival, zones, WEEK + 5, 2)
        self.assertEqual(data[0][WEEK - 1, 0], 3)
        self.assertTrue(data[2][WEEK - 2])
        self.assertFalse(data[2][WEEK])
        self.assertEqual(data[1][WEEK, 0, 0], 2)
        self.assertEqual(data[1][WEEK + 1, 0, 1], 3)
        zones[2:] = 2
        revised = grid(pickup, arrival, zones, WEEK + 5, 2)
        for h in [1, 2, 4]:
            origin = np.array([WEEK])
            np.testing.assert_array_equal(
                features(data, origin, h), features(revised, origin, h)
            )

    def test_delayed_more_than_a_week(self):
        data = grid(
            np.array([START]),
            np.array([START + (WEEK + 1) * 900]),
            np.array([1]),
            WEEK + 2,
            1,
        )
        self.assertEqual(data[0][0, 0], 1)
        self.assertEqual(features(data, np.array([WEEK]), 1)[0, 8], 0)
        self.assertEqual(data[1].sum(), 0)

    def test_invalid_arrival(self):
        with self.assertRaises(ValueError):
            grid(np.array([START]), np.array([START - 1]), np.array([1]))

    def test_zero_denominator(self):
        self.assertIsNone(scores(np.zeros(4), np.ones(4))["wape"])
