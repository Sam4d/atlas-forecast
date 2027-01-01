"""Expanding-window backtests for cumulative pickups over the next 15/30/60 min."""

import csv
import hashlib
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np

from atlas.batch import NY, SEED, digest, publish
from atlas.config import settings
from atlas.jobs.lake import connect, prepare, relation

first, end_month = settings.bounds(NY)
START = int(first.timestamp())
DAY, WEEK, N, Z = 96, 672, (int(end_month.timestamp()) - START) // 900, 263
COLUMNS = [
    "zone",
    "weekday",
    "slot",
    "last15",
    "last30",
    "last45",
    "last60",
    "previous_day",
    "previous_week",
    "feed_missing",
]


def grid(pickup, arrival, zone, n=N, z=Z):
    """Each row is a forecast origin. A feed gap means no citywide arrivals in (t-15,t]."""
    bucket = (pickup - START) // 900
    ready = (arrival - START + 899) // 900
    if np.any(arrival < pickup):
        raise ValueError("Arrival precedes pickup")
    if np.any((bucket < 0) | (bucket >= n) | (zone < 1) | (zone > z)):
        raise ValueError("Outside grid")
    truth = np.zeros((n, z), dtype=np.int32)
    np.add.at(truth, (bucket, zone - 1), 1)
    lags = np.zeros((n, z, 4), dtype=np.int32)
    # A past bucket can still be incomplete. Count only rows available by this origin.
    for k in range(1, 5):
        origin = bucket + k
        mask = (origin < n) & (ready <= origin)
        np.add.at(lags[:, :, k - 1], (origin[mask], zone[mask] - 1), 1)
    missing = np.bincount(ready[ready < n], minlength=n) == 0
    # Keep sparse corrections for records that outlive the training embargo.
    slow = ready > bucket + 5
    return truth, lags, missing, (bucket[slow], zone[slow] - 1, ready[slow])


def totals(y, origins, horizon):
    return sum(y[origins + k] for k in range(horizon))


def known_totals(data, starts, horizon, cutoffs):
    """Subtract arrivals that were still unavailable at each forecast or fit."""
    values = totals(data[0], starts, horizon)
    bucket, zone, ready = data[3]
    if not len(bucket):
        return values
    # The same target bucket can belong to several overlapping horizons.
    index = np.full(len(data[0]), -1, dtype=int)
    index[starts] = np.arange(len(starts))
    limits = np.broadcast_to(cutoffs, len(starts))
    for k in range(horizon):
        pos = index[bucket - k]
        hidden = (bucket >= k) & (pos >= 0) & (ready > limits[pos])
        np.add.at(values, (pos[hidden], zone[hidden]), -1)
    return values


def features(data, origins, horizon):
    y, lags, missing = data[:3]
    if origins.min() < WEEK or horizon not in (1, 2, 4):
        raise ValueError("Insufficient seasonal history or unsupported horizon")
    zones = y.shape[1]
    x = np.empty((len(origins), zones, len(COLUMNS)), dtype=np.float32)
    x[:, :, 0] = np.arange(1, zones + 1)
    local = [datetime.fromtimestamp(START + int(i) * 900, NY) for i in origins]
    x[:, :, 1] = np.array([d.weekday() for d in local])[:, None]
    x[:, :, 2] = np.array([d.hour * 4 + d.minute // 15 for d in local])[:, None]
    x[:, :, 3:7] = lags[origins]
    x[:, :, 7] = known_totals(data, origins - DAY, horizon, origins)
    x[:, :, 8] = known_totals(data, origins - WEEK, horizon, origins)
    x[:, :, 9] = missing[origins, None]
    return x.reshape(-1, len(COLUMNS))


def scores(actual, pred):
    error = np.abs(actual - pred)
    denominator = float(actual.sum())
    return {
        "mae": float(error.mean()),
        "wape": float(error.sum() / denominator) if denominator else None,
    }


def load_grid(root):
    with connect() as db:
        rows = db.execute(f"""SELECT pickup_s,available_s,zone_id FROM {relation(root)}
            WHERE pickup_month='{settings.month}'""").fetchnumpy()
    data = grid(rows["pickup_s"], rows["available_s"], rows["zone_id"])
    # Perturb unseen records, including delayed trips picked up before the cutoff.
    cutoff = 21 * DAY
    altered = rows["zone_id"].copy()
    future = rows["available_s"] > START + cutoff * 900
    altered[future] = altered[future] % Z + 1
    other = grid(rows["pickup_s"], rows["available_s"], altered)
    for h in (1, 2, 4):
        origins = np.arange(WEEK, cutoff + 1)
        np.testing.assert_array_equal(
            features(data, origins, h), features(other, origins, h)
        )
    return data, int(future.sum())


def train(root, out):
    import lightgbm as lgb

    data, changed = load_grid(root)
    y, lags, missing = data[:3]
    np.savez_compressed(
        out / "grid.npz", counts=y, known_lags=lags, feed_missing=missing
    )
    report = {
        "seed": SEED,
        "snapshot": root.name,
        "lightgbm": lgb.__version__,
        "changed_future": changed,
        "missing_slots": int(missing.sum()),
        "grid_cells": y.size,
        "metrics": {},
    }
    ranking = []
    for h in (1, 2, 4):
        folds = []
        for start, end in [(21 * DAY, 26 * DAY), (26 * DAY, N)]:
            # The final training outcome must have had an hour to arrive by fit time.
            fit = np.arange(WEEK, start - h - 4 + 1)
            test = np.arange(start, end - h + 1)
            x = features(data, fit, h)
            dataset = lgb.Dataset(
                x,
                label=known_totals(data, fit, h, start).ravel(),
                feature_name=COLUMNS,
                categorical_feature=["zone", "weekday"],
            )
            model = lgb.train(
                {
                    "objective": "poisson",
                    "verbosity": -1,
                    "num_threads": settings.workers,
                    "learning_rate": 0.1,
                    "num_leaves": 31,
                    "seed": SEED,
                    "deterministic": True,
                    "force_col_wise": True,
                },
                dataset,
                num_boost_round=70,
            )
            model.save_model(str(out / f"model_{h * 15}_{start}.txt"))
            tx = features(data, test, h)
            pred = model.predict(tx, num_threads=settings.workers).reshape(-1, Z)
            actual = totals(y, test, h)
            naive = tx[:, 8].reshape(-1, Z)
            folds.append((actual, naive, pred))
            np.savez_compressed(
                out / f"predictions_{h * 15}_{start}.npz",
                origin_s=START + test * 900,
                actual=actual,
                seasonal=naive,
                lightgbm=pred,
            )
        actual, naive, pred = [np.concatenate(a) for a in zip(*folds)]
        result = {
            "seasonal": scores(actual, naive),
            "lightgbm": scores(actual, pred),
            "samples": actual.size,
            "folds": [[scores(a, b), scores(a, c)] for a, b, c in folds],
        }
        report["metrics"][str(h * 15)] = result
        print(h * 15, result, flush=True)
        for z in range(Z):
            ranking.append(
                [
                    h * 15,
                    z + 1,
                    int(actual[:, z].sum()),
                    scores(actual[:, z], naive[:, z])["mae"],
                    scores(actual[:, z], pred[:, z])["mae"],
                ]
            )
    with (out / "zones.csv").open("w") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "minutes",
                "zone",
                "sum_overlapping_targets",
                "seasonal_mae",
                "lightgbm_mae",
            ]
        )
        writer.writerows(sorted(ranking, key=lambda r: (r[0], -r[2], r[1])))
    publish(out / "metrics.json", report)


if __name__ == "__main__":
    root = prepare()
    with TemporaryDirectory(dir=root) as tmp:
        stage = Path(tmp)
        train(root, stage)
        # Immutable results allow replay and later model versions to coexist.
        key = hashlib.sha256((stage / "metrics.json").read_bytes()).hexdigest()
        target = root / ("forecast-" + key)
        if not target.exists():
            stage.rename(target)
        elif {p.name: digest(p) for p in stage.iterdir()} != {
            p.name: digest(p) for p in target.iterdir()
        }:
            raise ValueError("Equal metrics with different forecast artifacts")
        else:
            print("Verified identical forecast files")
        print(target)
