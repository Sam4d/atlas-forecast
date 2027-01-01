"""Build the compact NYC TLC zone index used by the public example."""

import json
from pathlib import Path
from urllib.request import urlretrieve

import shapefile
from pyproj import Transformer
from shapely import set_precision, to_geojson
from shapely.geometry import shape
from shapely.ops import transform

raw = Path("artifacts/decision/taxi_zones.zip")
raw.parent.mkdir(parents=True, exist_ok=True)
if not raw.exists():
    urlretrieve("https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip", raw)
convert = Transformer.from_crs(2263, 4326, always_xy=True)
out = []
for item in shapefile.Reader(str(raw)).iterShapeRecords():
    geo = transform(convert.transform, shape(item.shape.__geo_interface__).simplify(10))
    out.append(
        [
            item.record["LocationID"],
            item.record["zone"],
            json.loads(to_geojson(set_precision(geo, 0.000001))),
        ]
    )
Path("configs/zones.json").write_text(json.dumps(out, separators=(",", ":")))
