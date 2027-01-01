"""Walk-forward decision study using official monthly NYC yellow taxi files."""

import hashlib
import itertools
import json
import os
import shutil
import tempfile
import time
from datetime import date, timedelta
from pathlib import Path
from urllib.request import urlopen

import duckdb
import numpy as np

ROOT = Path("artifacts/decision")
FIRST = date(2023, 10, 1)
BEGIN = date(2024, 1, 1)
END = date(2026, 1, 1)
DAY = 96
WEEK = 7 * DAY
START = (BEGIN - FIRST).days * DAY
N = (END - FIRST).days * DAY
Z = 263
HOLIDAYS = (
    "01-01",
    "01-15",
    "02-19",
    "05-27",
    "06-19",
    "07-04",
    "09-02",
    "10-14",
    "11-11",
    "11-28",
    "12-25",
)
HOLIDAYS25 = (
    "01-01",
    "01-20",
    "02-17",
    "05-26",
    "06-19",
    "07-04",
    "09-01",
    "10-13",
    "11-11",
    "11-27",
    "12-25",
)
MONTHS = [f"2023-{m:02}" for m in range(10, 13)] + [
    f"{y}-{m:02}" for y in (2024, 2025) for m in range(1, 13)
]
RAW = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{}.parquet"


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def collect(root=ROOT):
    raw = root / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    counts = np.zeros((N, Z, 5), dtype=np.int32)
    files = []
    with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
        for month in MONTHS:
            path = raw / f"{month}.parquet"
            if not path.exists():
                with (
                    urlopen(RAW.format(month), timeout=120) as response,
                    tempfile.NamedTemporaryFile(dir=raw, delete=False) as temp,
                ):
                    shutil.copyfileobj(response, temp)
                db.read_parquet(temp.name).limit(1).fetchall()
                os.replace(temp.name, path)
            sha = digest(path)
            db.read_parquet(str(path)).create_view("raw", replace=True)
            total = db.execute("SELECT count(*) FROM raw").fetchone()[0]
            # Civil quarters. A trip ending after the issue cutoff cannot enter a lag.
            block = db.execute(
                """WITH valid AS (
             SELECT PULocationID AS z, tpep_pickup_datetime AS p, tpep_dropoff_datetime AS d,
             time_bucket(interval '15 minutes', tpep_pickup_datetime) AS bucket
             FROM raw WHERE PULocationID BETWEEN 1 AND 263
             AND tpep_pickup_datetime>=?::DATE AND tpep_pickup_datetime<?::DATE+interval '1 month'
             AND tpep_dropoff_datetime BETWEEN tpep_pickup_datetime AND tpep_pickup_datetime+interval '48 hours'
             AND isfinite(fare_amount) AND abs(fare_amount)<9e16
             AND NOT (date(tpep_pickup_datetime) IN (DATE '2023-11-05',DATE '2024-11-03',DATE '2025-11-02') AND hour(tpep_pickup_datetime)=1)
             AND NOT (date(tpep_pickup_datetime) IN (DATE '2024-03-10',DATE '2025-03-09') AND hour(tpep_pickup_datetime)=2)
             AND NOT (date(tpep_dropoff_datetime) IN (DATE '2023-11-05',DATE '2024-11-03',DATE '2025-11-02') AND hour(tpep_dropoff_datetime)=1)
             AND NOT (date(tpep_dropoff_datetime) IN (DATE '2024-03-10',DATE '2025-03-09') AND hour(tpep_dropoff_datetime)=2)
             )
             SELECT date_diff('minute',DATE '2023-10-01',bucket)//15 AS i,z-1 AS j,count(*) AS y,
             count(*) FILTER(d<=bucket+interval '14 minutes') AS a,
             count(*) FILTER(d<=bucket+interval '29 minutes') AS b,
             count(*) FILTER(d<=bucket+interval '44 minutes') AS c,
             count(*) FILTER(d<=bucket+interval '59 minutes') AS e
             FROM valid GROUP BY i,j""",
                [month + "-01"] * 2,
            ).fetchnumpy()
            counts[block["i"], block["j"]] = np.column_stack(
                [block[k] for k in "yabce"]
            )
            files.append(
                {
                    "month": month,
                    "sha256": sha,
                    "raw": total,
                    "used": int(block["y"].sum()),
                }
            )
            print(month, files[-1]["used"], flush=True)
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        path = Path(tmp) / "cube.npy"
        np.save(path, counts)
        (root / "inputs.json").write_text(
            json.dumps({"files": files, "cube_hash": digest(path)}, indent=2)
        )
        path.replace(root / "cube.npy")


def slot(d):
    return (d - FIRST).days * DAY


def calendar():
    valid = np.ones(N, dtype=bool)
    for d, h in [
        ("2023-11-05", 1),
        ("2024-03-10", 2),
        ("2024-11-03", 1),
        ("2025-11-02", 1),
        ("2025-03-09", 2),
    ]:
        i = slot(date.fromisoformat(d)) + h * 4
        valid[i : i + 4] = False
    special = np.zeros(N, dtype=bool)
    for d in (
        ["2023-11-23", "2023-12-25"]
        + ["2024-" + s for s in HOLIDAYS]
        + ["2025-" + s for s in HOLIDAYS25]
    ):
        i = slot(date.fromisoformat(d))
        special[i : i + DAY] = True
    return valid, special


VALID, HOLIDAY = calendar()
METHODS = ("fixed", "recent", "last_week", "four_weeks", "trend", "lightgbm")


def origins(start, end, h):
    i = np.arange(start, end - h + 1)
    # Require observable recent lags and unambiguous local timestamps for every label.
    mask = np.ones(len(i), dtype=bool)
    for week in range(5):
        for k in range(-4, h):
            mask &= VALID[i - week * WEEK + k]
    return i[mask]


def design(cube, i, h):
    y = cube[:, :, 0]
    weekly = np.stack([sum(y[i - w * WEEK + k] for k in range(h)) for w in range(1, 5)])
    mean = weekly.mean(axis=0, dtype=np.float32)
    lags = [cube[i - k, :, k] for k in range(1, 5)]
    seen = sum(lags)
    seasonal = (
        sum(cube[i - w * WEEK - k, :, k] for w in range(1, 5) for k in range(1, 5)) / 4
    )
    trend = np.maximum(0, mean + (seen - seasonal) * (h / 4))
    x = np.empty((len(i), Z, 13), np.float32)
    x[:, :, 0] = np.arange(Z)
    x[:, :, 1] = (i % DAY)[:, None]
    x[:, :, 2] = ((i // DAY + FIRST.weekday()) % 7)[:, None]
    x[:, :, 3] = HOLIDAY[i, None]
    for k, lag in enumerate(lags):
        x[:, :, k + 4] = lag
    x[:, :, 8] = weekly[0]
    x[:, :, 9] = mean
    x[:, :, 10] = seasonal
    x[:, :, 11] = trend
    x[:, :, 12] = weekly.std(axis=0)
    return x.reshape(-1, 13), weekly[0], mean, trend


def truth(cube, i, h):
    return sum(cube[i + k, :, 0] for k in range(h))


def metrics(days):
    total = sum(d["actual"] for d in days)
    cells = sum(d["windows"] for d in days) * Z
    out = {}
    for name in METHODS:
        error = sum(d[name]["error"] for d in days)
        out[name] = {
            "mae": round(error / cells, 5),
            "wape": round(error / total, 6),
            "top10_share": round(sum(d[name]["captured"] for d in days) / total, 6),
            "covered": round(sum(d[name]["covered"] for d in days) / cells, 6),
            "mean_width": round(sum(d[name]["width"] for d in days) / cells, 4),
        }
    return out


def choose(scores):
    # Use only development dates. A more costly model must earn its place on BOTH goals.
    simpler = min(("four_weeks", "trend"), key=lambda m: scores[m]["wape"])
    light = scores["lightgbm"]
    base = scores[simpler]
    if (
        light["wape"] <= 0.98 * base["wape"]
        and light["top10_share"] >= base["top10_share"] + 0.0025
    ):
        return "lightgbm"
    return simpler


def paired(days, method, other):
    rng = np.random.default_rng(8100)
    arr = np.array(
        [[d[method]["captured"] - d[other]["captured"], d["actual"]] for d in days]
    )
    blocks = np.array([arr[i : i + 7].sum(axis=0) for i in range(0, len(arr), 7)])
    samples = blocks[rng.integers(len(blocks), size=(3000, len(blocks)))].sum(axis=1)
    return np.quantile(samples[:, 0] / samples[:, 1], [0.025, 0.975]).round(6).tolist()


def evaluate(cube, h, save):
    import lightgbm as lgb

    days = []
    prev = None
    boundaries = [slot(date.fromisoformat(m + "-01")) for m in MONTHS[2:]] + [N]
    # December 2023 supplies past forecast errors for January's ranges.
    for start, end in itertools.pairwise(boundaries):
        train = origins(start - 31 * DAY, start - 2 * DAY, h)
        train = np.random.default_rng(8100 + start).choice(train, 800, replace=False)
        x = design(cube, train, h)[0]
        model = lgb.train(
            {
                "objective": "poisson",
                "num_threads": 2,
                "num_leaves": 31,
                "learning_rate": 0.1,
                "seed": 8100,
                "deterministic": True,
                "force_col_wise": True,
                "verbosity": -1,
            },
            lgb.Dataset(x, label=truth(cube, train, h).ravel()),
            num_boost_round=60,
        )
        del x
        i = origins(start, end, h)
        x, last, mean, trend = design(cube, i, h)
        guess = model.predict(x, num_threads=2).reshape(len(i), Z)
        recent = x[:, 4:8].sum(axis=1).reshape(len(i), Z) * (h / 4)
        del x
        fixed = np.broadcast_to(
            cube[start - 30 * DAY : start - 2 * DAY, :, 0].mean(axis=0) * h, mean.shape
        )
        actual = truth(cube, i, h)
        month_days = {}
        for day in np.unique(i // DAY):
            selector = i // DAY == day
            month_days[day] = {
                "date": (FIRST + timedelta(days=int(day))).isoformat(),
                "windows": int(selector.sum()),
                "actual": int(actual[selector].sum()),
                "holiday": bool(HOLIDAY[day * DAY]),
            }
        next_width = {}
        for name, p in zip(METHODS, (fixed, recent, last, mean, trend, guess)):
            err = np.abs(actual - p)
            scale = np.sqrt(p + 1)
            # Withhold two days so all labels used for calibration have matured.
            next_width[name] = np.quantile(
                err[i < end - 2 * DAY - h] / scale[i < end - 2 * DAY - h],
                0.9,
                axis=0,
                method="higher",
            )
            if prev is None:
                continue
            delta = prev[name] * scale
            low = np.maximum(0, np.floor(p - delta))
            high = np.ceil(p + delta)
            cover = (actual >= low) & (actual <= high)
            width = high - low
            top = np.argsort(-p, axis=1, kind="stable")[:, :10]
            hits = np.take_along_axis(actual, top, axis=1)
            shown = np.take_along_axis(cover, top, axis=1)
            spans = np.take_along_axis(width, top, axis=1)
            for day, row in month_days.items():
                sel = i // DAY == day
                row[name] = {
                    "error": round(float(err[sel].sum()), 4),
                    "captured": int(hits[sel].sum()),
                    "covered": int(cover[sel].sum()),
                    "top_covered": int(shown[sel].sum()),
                    "top_width": int(spans[sel].sum()),
                    "width": int(width[sel].sum()),
                }
        if prev is not None:
            days.extend(month_days.values())
        prev = next_width
        print(h * 15, month_days[next(iter(month_days))]["date"], len(i), flush=True)
    dev = [r for r in days if r["date"] < "2024-09-29"]
    test = [r for r in days if "2024-10" <= r["date"] < "2025"]
    blind = [r for r in days if r["date"] >= "2025"]
    choice = choose(metrics(dev))
    save.write_text("".join(json.dumps(d, separators=(",", ":")) + "\n" for d in days))
    return {
        "origins": sum(d["windows"] for d in days),
        "days": len(days),
        "chosen": choice,
        "annual": metrics([r for r in days if r["date"] < "2025"]),
        "holidays": metrics([r for r in days if r["holiday"] and r["date"] < "2025"]),
        "year2025": metrics(blind),
        "holidays2025": metrics([r for r in blind if r["holiday"]]),
        "origins2025": sum(r["windows"] for r in blind),
        "year2025_lift_interval": {
            m: paired(blind, choice, m) for m in METHODS if m != choice
        },
        "development": metrics(dev),
        "confirmation": metrics(test),
        "confirmation_lift_interval": {
            m: paired(test, choice, m) for m in METHODS if m != choice
        },
        "months": {
            m: metrics([r for r in days if r["date"].startswith(m)]) for m in MONTHS[3:]
        },
    }


def study(root=ROOT, refresh=False):
    import resource

    import lightgbm as lgb

    started = time.monotonic()
    if (
        refresh
        or not (root / "cube.npy").exists()
        or not (root / "inputs.json").exists()
        or [r["month"] for r in json.loads((root / "inputs.json").read_text())["files"]]
        != MONTHS
    ):
        collect(root)
    manifest = json.loads((root / "inputs.json").read_text())
    if digest(root / "cube.npy") != manifest["cube_hash"]:
        raise ValueError("Input grid checksum changed")
    cube = np.load(root / "cube.npy", mmap_mode="r")
    result = {
        "inputs": manifest,
        "lightgbm": lgb.__version__,
        "numpy": np.__version__,
        "duckdb": duckdb.__version__,
    }
    for h in (1, 2, 4):
        result[str(h * 15)] = evaluate(cube, h, root / f"days-{h * 15}.jsonl")
        result["elapsed_s"] = round(time.monotonic() - started, 2)
        result["peak_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        (root / "study.json").write_text(json.dumps(result, indent=2))


if __name__ == "__main__":
    study(refresh=True)
