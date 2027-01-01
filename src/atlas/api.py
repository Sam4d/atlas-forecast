"""Local read-only Atlas API. Validate identifiers before resolving snapshots."""

import hmac
import json
import os
import uuid
from typing import Annotated, Literal

import numpy as np
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import PlainTextResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel

from atlas.batch import ROOT
from atlas.config import DEFAULT, settings
from atlas.jobs.lake import connect

app = FastAPI(title="Atlas", version="1.0")
bearer = HTTPBearer(auto_error=False)
Month = Annotated[str, Query(pattern=r"^[0-9]{4}-(0[1-9]|1[0-2])$")]
Zone = Annotated[int, Path(ge=1, le=263)]
Limit = Annotated[int, Query(ge=1, le=1000)]
Offset = Annotated[int, Query(ge=0)]
requests = 0


def authorize(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
):
    expected = os.getenv("ATLAS_API_TOKEN")
    if not expected:
        raise HTTPException(503, "API token not configured")
    if not credentials or not hmac.compare_digest(
        expected.encode(), credentials.credentials.encode()
    ):
        raise HTTPException(401, "Invalid bearer token")


api = APIRouter(prefix="/v1", dependencies=[Depends(authorize)])


@app.middleware("http")
async def identify(request: Request, call_next):
    global requests
    requests += 1
    response = await call_next(request)
    response.headers["X-Request-ID"] = uuid.uuid4().hex
    return response


def read(path):
    if not path.is_file():
        raise HTTPException(404, "Artifact unavailable")
    return json.loads(path.read_text())


def lake(month):
    snapshot = read(ROOT / "yellow" / month / "manifest.json")["snapshot"]
    base = ROOT / "lake"
    return (base if month == DEFAULT["partition"] else base / month) / snapshot


@app.get("/health")
def health():
    return {"status": "alive"}


@app.get("/ready")
def ready():
    if (
        not os.getenv("ATLAS_API_TOKEN")
        or not (ROOT / "yellow" / settings.month / "manifest.json").is_file()
        or not (lake(settings.month) / "demand.parquet").is_file()
    ):
        raise HTTPException(
            503, "Publish a warehouse month and configure authentication"
        )
    return {"month": settings.month}


@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    return f"atlas_api_requests_total {requests}\n"


@api.get("/datasets")
def datasets():
    return ["yellow", *sorted(p.stem for p in (ROOT / "registry").glob("*.json"))]


@api.get("/datasets/{name}")
def dataset(name: str, month: Month = settings.month):
    if name not in datasets():
        raise HTTPException(404, "Unknown dataset")
    folder = ROOT / "yellow" / month if name == "yellow" else ROOT / "bronze" / name
    data = read(folder / "manifest.json")
    return {k: v for k, v in data.items() if k != "source"}


@api.get("/datasets/{name}/schema")
def schema(name: str, month: Month = settings.month):
    return dataset(name, month)["schema"]


@api.get("/datasets/{name}/lineage")
def lineage(name: str, month: Month = settings.month):
    record = dataset(name, month)
    return {key: record[key] for key in ("input_hash", "snapshot", "outputs")}


@api.get("/datasets/yellow/quality")
def quality(month: Month = settings.month):
    record = dataset("yellow", month)
    result = {key: record[key] for key in ("accepted", "quarantined", "source_count")}
    path = lake(month) / "quality.json"
    result["validation"] = read(path) if path.exists() else None
    return result


@api.get("/zones")
def zones():
    return list(range(1, 264))


class Window(BaseModel):
    window_s: int
    pickups: int
    booked_fare_cents: int


@api.get("/zones/{zone}/demand")
def demand(
    zone: Zone, month: Month = settings.month, limit: Limit = 100, offset: Offset = 0
) -> list[Window]:
    source = lake(month) / "demand.parquet"
    if not source.is_file():
        raise HTTPException(404, "Month not published")
    with connect() as db:
        rows = db.execute(
            """SELECT window_s,pickups,booked_fare_cents FROM read_parquet(?)
           WHERE zone_id=? ORDER BY window_s LIMIT ? OFFSET ?""",
            [str(source), zone, limit, offset],
        ).fetchall()
    return [Window(window_s=t, pickups=n, booked_fare_cents=c) for t, n, c in rows]


@api.get("/zones/{zone}/revenue")
def revenue(zone: Zone, month: Month = settings.month):
    source = lake(month) / "demand.parquet"
    if not source.is_file():
        raise HTTPException(404, "Month not published")
    with connect() as db:
        total = db.execute(
            "SELECT sum(booked_fare_cents) FROM read_parquet(?) WHERE zone_id=?",
            [str(source), zone],
        ).fetchone()[0]
    return {"booked_fare_cents": int(total) if total is not None else None}


@api.get("/zones/{zone}/forecast")
def forecast(
    zone: Zone,
    month: Month = settings.month,
    horizon: Literal["15", "30", "60"] = "15",
    limit: Limit = 100,
    offset: Offset = 0,
):
    runs = list(lake(month).glob("forecast-*/metrics.json"))
    if len(runs) != 1:
        raise HTTPException(409, "Expected one published forecast version")
    rows = []
    for part in sorted(runs[0].parent.glob(f"predictions_{horizon}_*.npz")):
        with np.load(part, allow_pickle=False) as data:
            times = data["origin_s"]
            if offset >= len(times):
                offset -= len(times)
                continue
            model = data["lightgbm"][:, zone - 1]
            baseline = data["seasonal"][:, zone - 1]
            for i in range(offset, len(times)):
                rows.append(
                    {
                        "origin_s": int(times[i]),
                        "model": float(model[i]),
                        "weekly": float(baseline[i]),
                    }
                )
                if len(rows) == limit:
                    return rows
            offset = 0
    return rows


@api.get("/forecasts/performance")
def performance(month: Month = settings.month):
    return [read(p) for p in sorted(lake(month).glob("forecast-*/metrics.json"))]


@api.get("/incidents")
def incidents(limit: Limit = 100, offset: Offset = 0):
    paths = sorted(
        (ROOT / "stream").glob("*/incident.json"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    return [read(p) for p in paths[offset : offset + limit]]


@api.get("/reconciliation")
def reconciliation(month: Month = settings.month):
    return read(lake(month) / "recovery.json")


@api.get("/dispatch")
def dispatch(source: Literal["bike", "taxi"] = "bike"):
    """Read the collector's last locked decision without starting any ingestion."""
    import sqlite3
    import time
    from contextlib import closing

    from atlas.dispatch import dashboard

    path = ROOT / "decision" / "dispatch.sqlite"
    if not path.exists():
        raise HTTPException(404, "Run the dispatch collector first")
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        return dashboard(db, source, time.time())


app.include_router(api)


@app.get("/", include_in_schema=False)
def console():
    from pathlib import Path as FilePath

    from fastapi.responses import FileResponse

    return FileResponse(FilePath(__file__).with_name("console.html"))


@api.get("/months")
def months():
    return sorted(p.parent.name for p in (ROOT / "yellow").glob("*/manifest.json"))


@api.get("/benchmarks")
def benchmarks(month: Month = settings.month):
    return [
        read(path)
        for name in ("duckdb", "spark")
        if (path := lake(month) / (name + ".json")).is_file()
    ]
