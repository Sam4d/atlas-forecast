"""Check the local cross-service recovery story against recorded state."""

import json
import time
from urllib.parse import urlencode
from urllib.request import urlopen

from atlas.batch import ROOT, publish
from atlas.flink import run_job
from atlas.jobs.lake import source
from atlas.stream import drill


def query(expr):
    url = "http://127.0.0.1:19090/api/v1/query?" + urlencode({"query": expr})
    with urlopen(url, timeout=10) as response:
        return json.load(response)["data"]["result"]


def demonstrate():
    _, lake = source()
    for name in ("demand.parquet", "quality.json", "recovery.json"):
        if not (lake / name).exists():
            raise RuntimeError(f"Missing {name}, run make platform-demo")
    report = drill(20000, "after-db", 1000, overlap=True)
    if not report["forecast_files"] or report["snapshot"] != lake.name:
        raise RuntimeError("Missing or mismatched forecast snapshot")
    run = report["run"]
    alerts = query(
        f'max_over_time(ALERTS{{alertname="AtlasBacklog",alertstate="firing",run="{run}"}}[3m])'
    )
    if not alerts:
        raise RuntimeError("Prometheus did not record the backlog alert")
    for _ in range(10):
        lag = query(f'atlas_lag{{run="{run}"}}')
        if (
            lag
            and float(lag[0]["value"][1]) == 0
            and not query(f'ALERTS{{alertname="AtlasBacklog",run="{run}"}}')
        ):
            break
        time.sleep(3)
    else:
        raise RuntimeError("Lag or alert failed to clear")
    run_job(run)
    folder = ROOT / "stream" / run
    publish(
        folder / "demonstration.json",
        {
            "incident": report,
            "alerts": alerts,
            "final_lag": lag,
            "flink": json.loads((folder / "flink.json").read_text()),
        },
    )
    print(folder / "demonstration.json")


if __name__ == "__main__":
    demonstrate()
