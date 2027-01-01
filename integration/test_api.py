import asyncio
import json

import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from atlas import api


def test_authenticated_demand(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "ROOT", tmp_path)
    monkeypatch.setenv("ATLAS_API_TOKEN", "test")
    asyncio.run(check_endpoints(tmp_path))


async def check_endpoints(tmp_path):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=api.app), base_url="http://atlas"
    ) as client:
        await request_cases(client, tmp_path)


async def request_cases(client, tmp_path):
    assert (await client.get("/ready")).status_code == 503
    assert (await client.get("/v1/datasets")).status_code == 401
    assert (await client.get("/v1/dispatch")).status_code == 401
    client.headers["Authorization"] = "Bearer test"
    assert (await client.get("/v1/zones/0/demand")).status_code == 422
    assert (await client.get("/v1/zones/1/demand?month=../")).status_code == 422
    import time

    from atlas.dispatch import issue, open_db, operator_batch

    assert (await client.get("/v1/dispatch")).status_code == 404
    assert (await client.get("/v1/dispatch?source=x")).status_code == 422
    db = open_db(tmp_path / "decision")
    now = int(time.time())
    operator_batch(db, {"published": now - 90, "pickups": []}, now - 90)
    operator_batch(
        db,
        {"published": now, "pickups": [{"id": "a", "zone": 42, "event_s": now}]},
        now,
    )
    issue(db, "taxi")
    db.close()
    result = (await client.get("/v1/dispatch?source=taxi")).json()
    assert result["rows"][0]["zone"] == 42
    assert not (await client.get("/v1/dispatch")).json()["rows"]
    month = api.settings.month
    base = tmp_path / "yellow" / month
    base.mkdir(parents=True)
    (base / "manifest.json").write_text(json.dumps({"snapshot": "v1"}))
    lake = api.lake(month)
    lake.mkdir(parents=True)
    pq.write_table(
        pa.table(
            {
                "zone_id": [42, 1, 42],
                "window_s": [900, 0, 0],
                "pickups": [2, 4, 1],
                "booked_fare_cents": [250, 300, 125],
            }
        ),
        lake / "demand.parquet",
    )
    assert (await client.get("/ready")).status_code == 200
    response = await client.get("/v1/zones/42/demand?limit=1&offset=1")
    assert response.headers["X-Request-ID"]
    assert response.json() == [
        {"window_s": 900, "pickups": 2, "booked_fare_cents": 250}
    ]
    assert (await client.get("/v1/zones/42/revenue")).json() == {
        "booked_fare_cents": 375
    }
