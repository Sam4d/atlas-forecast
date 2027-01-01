"""Failure boundaries for operator and station decisions, with a deterministic clock."""

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np

from atlas import dispatch as d
from atlas import year

T = 1750000500  # UTC quarter
T -= T % d.STEP
W = 7 * d.DAY


def row(key, t, zone=42):
    return {"id": key, "event_s": t, "zone": zone}


class DispatchTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.db = d.open_db(self.root)
        self.addCleanup(self.db.close)

    def pulse(self, start, end):
        with self.db:
            self.db.executemany(
                "INSERT OR IGNORE INTO polls VALUES('taxi',?,?)",
                [(t, t + 5) for t in range(start, end + 1, 60)],
            )

    def send(self, ts, *events):
        d.operator_batch(self.db, {"published": ts, "pickups": list(events)}, ts + 1)

    def test_idempotent_batch_and_conflict(self):
        first = row("a", T - 10)
        self.send(T, first, first, row("b", T - 10))
        self.send(T + 3600, first)
        with self.assertRaises(ValueError):
            self.send(T + 7200, row("new", T), row("a", T, 3))
        self.assertEqual(
            self.db.execute("select count(*) from events").fetchone()[0], 2
        )
        self.assertEqual(d.latest(self.db, "taxi", T + 8000), T + 3600)
        self.assertEqual(d.counts(self.db, "taxi", T - 10, T, T + 1).sum(), 2)

    def test_invalid_inbox_is_quarantined(self):
        folder = self.root / "inbox"
        folder.mkdir()
        (folder / "wrong.json").write_text("{")
        (folder / "good.json").write_text(
            json.dumps({"published": T, "pickups": [row("a", T)]})
        )
        d.inbox(self.db, self.root)
        d.inbox(self.db, self.root)
        self.assertEqual(len(list((self.root / "rejected").glob("*"))), 1)
        self.assertEqual(len(list((self.root / "accepted").glob("*"))), 1)
        self.assertEqual(
            self.db.execute("select count(*) from events").fetchone()[0], 1
        )

    def test_no_future_records_and_stable_after_restart(self):
        self.pulse(T - 3600, T - 120)
        self.send(T - 90, row("a", T - 200))
        self.send(T + 5, row("late", T - 300, 1))
        first = d.issue(self.db, "taxi", lambda: T - 60)
        self.assertEqual(first["top"][0], 42)
        self.assertEqual(first["prediction"][0], 0)
        self.assertLess(first["issued"], first["start"])
        self.db.close()
        self.db = d.open_db(self.root)
        self.addCleanup(self.db.close)
        self.assertEqual(first, d.issue(self.db, "taxi", lambda: T - 1))
        with self.assertRaises(sqlite3.IntegrityError), self.db:
            self.db.execute("update decisions set body='{}'")

    def test_local_week_survives_clock_change(self):
        from datetime import datetime

        after = datetime(2025, 3, 12, 12, tzinfo=d.LOCAL).timestamp()
        self.assertEqual(after - d.prior_week(after, 1), W - 3600)
        gap = datetime(2025, 3, 16, 2, tzinfo=d.LOCAL).timestamp()
        self.assertIsNone(d.prior_week(gap, 1))

    def test_quiet_feed_does_not_rank_ten_arbitrary_zones(self):
        self.pulse(T - 3600, T - 120)
        result = d.issue(self.db, "taxi", lambda: T - 60)
        self.assertEqual(result["top"], [])
        self.assertEqual(d.evaluate_prediction(result, np.ones(263))["captured"], 0)

    def test_missed_deadline_is_not_backdated(self):
        self.pulse(T - 3600, T - 120)
        clock = iter([T - 1, T + 1])
        self.assertIsNone(d.issue(self.db, "taxi", lambda: next(clock)))
        self.assertFalse(self.db.in_transaction)
        self.assertIsNone(self.db.execute("SELECT * FROM decisions").fetchone())

    def test_burst_after_outage_uses_only_known_data(self):
        for w in range(1, 5):
            t = T - w * W
            self.pulse(t - 3600, t + 900)
            self.send(t + 400, row(str(w), t, 21))
        initial = d.issue(self.db, "taxi", lambda: T - 60)
        self.assertTrue(initial["stale"])
        self.assertEqual(initial["weeks"], 4)
        self.assertEqual(initial["prediction"][20], 1)
        self.assertEqual(initial["method"], "weekly fallback")
        self.send(T + 8000, *[row(f"burst{i}", T - 30) for i in range(200)])
        self.assertEqual(d.counts(self.db, "taxi", T - 900, T, T).sum(), 0)
        self.assertEqual(d.counts(self.db, "taxi", T - 900, T, T + 8100).sum(), 200)
        self.assertEqual(initial, d.issue(self.db, "taxi", lambda: T - 1))

    def test_trend_corrects_using_historical_receipt_cutoffs(self):
        for w in range(1, 5):
            t = T - w * W
            self.pulse(t - 3600, t + 900)
            self.send(
                t + 500, row(f"target{w}", t), row(f"arrived-after-issue{w}", t - 300)
            )
        self.pulse(T - 3600, T - 120)
        self.send(T - 70, *[row(f"x{i}", T - 90) for i in range(8)])
        r = d.issue(self.db, "taxi", lambda: T - 60)
        self.assertFalse(r["stale"])
        self.assertEqual(r["prediction"][41], 3)
        self.assertLessEqual(r["lower"][41], 3)
        self.assertGreaterEqual(r["upper"][41], 3)

    def test_boundary_and_late_correction(self):
        self.pulse(T - 3600, T + 900)
        self.send(T - 90, row("p", T - 200))
        forecast = d.issue(self.db, "taxi", lambda: T - 60)
        self.send(
            T + 900, row("first", T), row("second", T + 899), row("next", T + 900)
        )
        d.settle(self.db, "taxi", T + 1079)
        self.assertEqual(
            self.db.execute("select count(*) from outcomes").fetchone()[0], 0
        )
        d.settle(self.db, "taxi", T + 1080)
        self.send(T + 8100, row("late", T + 500))
        d.settle(self.db, "taxi", T + 8200)
        result = d.dashboard(self.db, "taxi", T + 8200)["score"]
        self.assertEqual(result["total"], 2)
        self.assertEqual(result["latest_total"], 3)
        self.assertEqual(result["captured"], 2)
        self.assertEqual(
            forecast,
            json.loads(self.db.execute("select body from decisions").fetchone()[0]),
        )

    def test_abstain_and_unscored_gap(self):
        self.assertIsNone(d.issue(self.db, "taxi", lambda: T - 60))
        self.pulse(T - 3600, T - 120)
        d.issue(self.db, "taxi", lambda: T - 60)
        d.settle(self.db, "taxi", T + 1080)
        self.assertFalse(d.dashboard(self.db, "taxi", T + 1080)["score"]["complete"])

    def test_fit_uses_only_past_scores_once_daily(self):
        y = [0] * 263
        p = [1] * 263
        for i in range(96):
            start = T - (i + 2) * 900
            body = {"prediction": p, "trend": p, "weekly": y}
            result = {"actual": y, "complete": True}
            self.db.execute(
                "insert into decisions values('taxi',?,?,?)",
                (start, start - 60, json.dumps(body)),
            )
            self.db.execute(
                "insert into outcomes values('taxi',?,?,?)",
                (start, start + 1080, json.dumps(result)),
            )
        self.db.commit()
        self.assertIsNone(d.retrain(self.db, "taxi", T - 901))
        fit = d.retrain(self.db, "taxi", T)
        self.assertEqual(fit["samples"], 96)
        self.assertEqual(fit["rule"], "weekly")
        self.assertIsNone(d.retrain(self.db, "taxi", T + 1))

    def test_review_respects_receipts_and_keeps_original_decisions(self):
        from atlas.review import replay, report

        self.pulse(T - 600, T + 1200)
        self.send(T - 120, row("prior", T - 200))
        self.send(T + 60, row("target", T + 30))
        self.send(T + 1140, row("late", T + 800))
        d.issue(self.db, "taxi", lambda: T - 60)
        d.settle(self.db, "taxi", T + 1200)
        audit = report(self.db, "taxi")
        self.assertEqual(audit["result"]["total"], 1)
        other = d.open_db(self.root / "scratch")
        self.addCleanup(other.close)
        summary = replay(self.db, other, "taxi")
        self.assertEqual(summary["total"], 1)
        self.assertEqual(summary["captured"], 1)
        self.assertEqual(report(self.db, "taxi"), audit)

    def test_station_changes_replayed_once(self):
        feed = self.root / "feed"
        feed.mkdir()
        for offset, bikes in [(0, 5), (60, 3), (120, 4), (400, 1)]:
            edition = T + offset
            (feed / f"{edition}.json").write_text(
                json.dumps(
                    {
                        "published": edition,
                        "received": edition + 2,
                        "rows": [["a", edition - 1, bikes]],
                    }
                )
            )
        with patch.object(d, "station_zones", return_value={"a": 42}):
            d.import_editions(self.db, self.root)
            d.import_editions(self.db, self.root)
        self.assertEqual(d.counts(self.db, "bike", T, T + 900, T + 61).sum(), 0)
        self.assertEqual(d.counts(self.db, "bike", T, T + 900, T + 900).sum(), 2)


class StudyTest(unittest.TestCase):
    def test_future_truth_does_not_enter_predictors(self):
        i = year.WEEK * 5
        data = np.zeros((i + 5, 263, 5), np.int32)
        for w in range(1, 5):
            data[i - w * year.WEEK, 0, 0] = w
        data[i - 1, 0, 1] = 4
        before = year.design(data, np.array([i]), 1)
        self.assertEqual(before[2][0, 0], 2.5)
        self.assertEqual(before[3][0, 0], 3.5)
        data[i - 1, 0, 0] = 200
        data[i:] = 100
        after = year.design(data, np.array([i]), 1)
        np.testing.assert_array_equal(before[0], after[0])

    def test_small_gain_does_not_select_expensive_model(self):
        scores = {m: {"wape": 0.3, "top10_share": 0.4} for m in year.METHODS}
        scores["lightgbm"]["wape"] = 0.295
        self.assertEqual(year.choose(scores), "four_weeks")
        scores["lightgbm"] = {"wape": 0.28, "top10_share": 0.41}
        self.assertEqual(year.choose(scores), "lightgbm")
