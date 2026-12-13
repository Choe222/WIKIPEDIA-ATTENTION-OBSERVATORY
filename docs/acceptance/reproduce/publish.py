"""Use local HadoopCatalog metadata and pin registry with the production publishers."""

import json
import sys
import time
from datetime import date
from pathlib import Path

import clickhouse_connect
from processing.common.manifest import validate_publication_manifest
from serving import load_clickhouse as loader
from serving.stream_publisher import StreamPublisherCoordinator


class Files:
    def put_object(self, Key, Body, **kwargs):
        path = Path(Key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(Body)


def local_table(s3_client, bucket, region, namespace, table, **kwargs):
    meta = Path("warehouse") / namespace / table / "metadata"
    v = (meta / "version-hint.text").read_text().strip()
    return loader.StaticTable.from_metadata((meta / f"v{v}.metadata.json").resolve().as_uri())


loader.load_iceberg_static_table = local_table
loader.get_iceberg_s3_properties_with_expiry = lambda region: ({}, None, None)
ch = clickhouse_connect.get_client(host="clickhouse", username="wiki_obs", database="wiki_obs")
loader.ensure_clickhouse_schema(ch)
opts = dict(
    s3_client=Files(), ch_client=ch, bucket="local", region="local", warehouse_prefix="warehouse"
)
kind = sys.argv[1]
start = time.time()
if kind == "stream":
    path = Path("stream/latest.json")
    coord = StreamPublisherCoordinator(
        manifest_loader=lambda: json.loads(path.read_text()),
        publish_fn=lambda manifest: loader.publish_stream_generation_atomically(
            **opts, manifest=manifest, manifest_uri=str(path)
        ),
    )
    result = coord.poll_once()
else:
    path = Path("gold.json")
    m = validate_publication_manifest(json.loads(path.read_text()), "hadoop", "file:///data/warehouse")
    d = date.fromisoformat(m["start_date"])
    result = loader.publish_generation_atomically(
        **opts, manifest=m, manifest_uri=str(path), start_date=d, end_date=d
    )
result.update(begin=start, finished=time.time())
print(result)
Path(f"{kind}-{int(start)}.json").write_text(json.dumps(result, default=str, indent=2))
