"""Independently check published arithmetic without training or network access."""

import argparse
import json
from datetime import date, timedelta
from pathlib import Path

METHODS = ("fixed", "recent", "last_week", "four_weeks", "trend", "lightgbm")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check_live(path):
    record = json.loads(path.read_text())
    d, r = record["decision"], record["result"]
    require(
        d["source"] == "bike"
        and d["cutoff"] <= d["issued"] < d["start"]
        and d["end"] == d["start"] + 900
        and r["deadline"] == d["end"] + 180
        and record["scored"] >= r["deadline"],
        "Invalid pilot timestamps",
    )
    y, p = r["actual"], d["prediction"]
    require(len(y) == len(p) == 263 and sum(y) == r["total"], "Invalid pilot totals")
    top = sorted(range(263), key=lambda i: -p[i])[:10]
    require(
        [i + 1 for i in top] == d["top"] and sum(y[i] for i in top) == r["captured"],
        "Invalid ranking",
    )
    require(
        abs(sum(abs(a - b) for a, b in zip(y, p)) - r["error"]) < 1e-6,
        "Invalid pilot error",
    )
    require(
        sum(l <= v <= h for l, v, h in zip(d["lower"], y, d["upper"], strict=True))
        == r["inside"],
        "Invalid pilot coverage",
    )
    print("Live pilot verified from saved zone totals", r["captured"], "of", r["total"])


def verify(root):
    if (root / "live.json").exists():
        check_live(root / "live.json")
    summary = json.loads((root / "study.json").read_text())
    sources = summary["inputs"]["files"]
    require(
        len({item["month"] for item in sources}) == 27, "Expected 27 distinct months"
    )
    for item in sources:
        require(
            item["raw"] >= item["used"] > 0 and len(item["sha256"]) == 64,
            "Incomplete source manifest",
        )
    for minutes in ("15", "30", "60"):
        run = summary[minutes]
        data = [
            json.loads(line)
            for line in (root / f"days-{minutes}.jsonl").read_text().splitlines()
        ]
        dates = [(date(2024, 1, 1) + timedelta(days=i)).isoformat() for i in range(731)]
        require(
            [d["date"] for d in data] == dates, "Missing, repeated or unsorted dates"
        )
        require(
            sum(d["windows"] for d in data) == run["origins"], "Incorrect window count"
        )
        for day in data:
            require(
                0 < day["windows"] <= 96 and day["actual"] > 0,
                "Invalid window or pickup total",
            )
            for method in METHODS:
                row = day[method]
                require(
                    0 <= row["captured"] <= day["actual"]
                    and 0 <= row["covered"] <= 263 * day["windows"]
                    and 0
                    <= row["top_covered"]
                    <= min(row["covered"], 10 * day["windows"])
                    and 0 <= row["top_width"] <= row["width"]
                    and row["error"] >= 0
                    and row["width"] >= 0,
                    "Invalid daily metrics",
                )
        subsets = {
            "annual": [d for d in data if d["date"] < "2025"],
            "year2025": [d for d in data if d["date"] >= "2025"],
            "development": [d for d in data if d["date"] < "2024-09-29"],
            "confirmation": [d for d in data if "2024-10" <= d["date"] < "2025"],
        }
        for key, year in [("holidays", "annual"), ("holidays2025", "year2025")]:
            subsets[key] = [d for d in subsets[year] if d["holiday"]]
            require(len(subsets[key]) == 11, "Expected the eleven holiday dates")
        for month in sorted({d[:7] for d in dates}):
            subsets[month] = [d for d in data if d["date"].startswith(month)]
        for group, days in subsets.items():
            metrics = run[group] if group in run else run["months"][group]
            actual = sum(day["actual"] for day in days)
            windows = sum(day["windows"] for day in days)
            for method in METHODS:
                totals = {
                    k: sum(day[method][k] for day in days)
                    for k in ("error", "captured", "covered", "width")
                }
                cells = windows * 263
                computed = {
                    "wape": round(totals["error"] / actual, 6),
                    "mae": round(totals["error"] / cells, 5),
                    "top10_share": round(totals["captured"] / actual, 6),
                    "covered": round(totals["covered"] / cells, 6),
                    "mean_width": round(totals["width"] / cells, 4),
                }
                require(
                    computed == metrics[method],
                    f"Mismatch for {minutes} {group} {method}",
                )
        print(
            minutes,
            "minutes:",
            run["origins"],
            "windows, 731 days, all reported group scores match.",
        )
        for key in ("annual", "year2025", "holidays2025"):
            rows = subsets[key]
            cells = sum(d["windows"] for d in rows) * 10
            print(
                key,
                "range coverage in chosen ten",
                round(100 * sum(d["trend"]["top_covered"] for d in rows) / cells, 2),
                "%, mean width",
                round(sum(d["trend"]["top_width"] for d in rows) / cells, 2),
            )
        if minutes == "15":
            for year in ("annual", "year2025"):
                days = subsets[year]
                print(
                    days[0]["date"][:4],
                    sum(d["actual"] for d in days),
                    "scored pickups",
                )
                for method in METHODS:
                    print(
                        " ",
                        method,
                        sum(d[method]["captured"] for d in days),
                        "in selected zones",
                    )
                print(
                    "Trend beats four weeks on",
                    sum(
                        d["trend"]["captured"] > d["four_weeks"]["captured"]
                        for d in days
                    ),
                    "days",
                )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "root", type=Path, nargs="?", default=Path("docs/evidence/dispatch")
    )
    verify(parser.parse_args().root)
