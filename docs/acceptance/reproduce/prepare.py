"""Replay verified local Wikimedia downloads through ingest_hour with filesystem storage."""

import hashlib
import json
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from botocore.exceptions import ClientError
from ingestion import ingest_pageviews as ing


class Disk:
    def head_object(self, Bucket, Key):
        if not Path(Key).is_file():
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"Metadata": json.loads(Path(Key + ".json").read_text())}

    def put_object(self, Key, Body, Metadata, **kwargs):
        path = Path(Key)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as out:
            while chunk := Body.read(1024 * 1024):
                out.write(chunk)
        Path(Key + ".json").write_text(json.dumps(Metadata))

    @contextmanager
    def get(self, url, **kwargs):
        with (Path("originals") / url.split("/")[-1]).open("rb") as raw:
            yield SimpleNamespace(status_code=200, raise_for_status=lambda: None, raw=raw)


disk = Disk()
for hour in range(24):
    ts = datetime(2026, 11, 1, hour, tzinfo=timezone.utc)
    src = Path("originals") / ing.build_wikimedia_url(ts).split("/")[-1]
    for _ in range(240):
        if src.exists():
            break
        time.sleep(2)
    assert src.exists(), src
    res = ing.ingest_hour(disk, disk, "local", ts, {b"en", b"en.m", b"vi", b"vi.m"})
    assert hashlib.sha256(src.read_bytes()).hexdigest() == res["original_sha256"]
    assert src.read_bytes() == Path(res["original_key"]).read_bytes()
    print(json.dumps(res), flush=True)
