"""Keep the first local receipt time of each Citi Bike feed edition."""

import json
import time
from pathlib import Path
from urllib.request import urlopen

URL = "https://gbfs.lyft.com/gbfs/1.1/bkn/en/"


def fetch(name):
    with urlopen(URL + name + ".json", timeout=15) as response:
        data = response.read(8_000_001)
    received = time.time()
    if len(data) > 8_000_000:
        raise ValueError("Unexpectedly large station feed")
    msg = json.loads(data)
    if (
        not msg["data"]["stations"]
        or type(msg["last_updated"]) is not int
        or not 0 < msg["last_updated"] <= received + 5
        or type(msg["ttl"]) is not int
        or msg["ttl"] < 0
    ):
        raise ValueError("Invalid station feed")
    return received, msg


def capture(root):
    from tempfile import NamedTemporaryFile

    folder = root / "feed"
    folder.mkdir(exist_ok=True, parents=True)
    received, msg = fetch("station_status")
    edition = msg["last_updated"]
    path = folder / f"{edition}.json"
    if not path.exists():
        rows = [
            [s["station_id"], s["last_reported"], s["num_bikes_available"]]
            for s in msg["data"]["stations"]
            if s["is_installed"]
            and s["is_renting"]
            and 0 < s["last_reported"] <= received
            and s["num_bikes_available"] >= 0
        ]
        if not rows:
            raise ValueError("No active stations")
        with NamedTemporaryFile(mode="w", dir=folder, delete=False) as f:
            json.dump({"received": received, "published": edition, "rows": rows}, f)
        tmp = Path(f.name)
        try:
            path.hardlink_to(tmp)
        except FileExistsError:
            pass
        finally:
            tmp.unlink()
    return max(60, msg["ttl"])


def station_zones(root, offline=False):
    import shapely

    index = json.loads(Path("configs/zones.json").read_text())
    polygons = shapely.STRtree([shapely.geometry.shape(row[2]) for row in index])
    path = root / "info.json"
    if not offline and (
        not path.exists() or time.time() - path.stat().st_mtime > 86400
    ):
        _, info = fetch("station_information")
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(info))
        tmp.replace(path)
    stations = json.loads(path.read_text())["data"]["stations"]
    points = shapely.points([(s["lon"], s["lat"]) for s in stations])
    i, j = polygons.query(points, predicate="within")
    return {stations[a]["station_id"]: index[b][0] for a, b in zip(i, j)}
