import gzip
import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition
from streaming.replay_producer import build_s3_key, replay_hour

conf = {"bootstrap.servers": "kafka:9092"}


class Disk:
    def get_object(self, Bucket, Key):
        return {"Body": open(Path("subset") / Key, "rb")}


if sys.argv[1] == "observe":
    consumer = Consumer({**conf, "group.id": "measure", "enable.auto.commit": False})
    while not Path("stop-observer").exists():
        end = [
            consumer.get_watermark_offsets(TopicPartition("accept", p), timeout=8, cached=False)[1]
            for p in range(2)
        ]
        commits = Path("checkpoint/commits")
        batch = max((int(f.name) for f in commits.glob("*") if f.name.isdecimal()), default=-1)
        offsets = [0, 0]
        if batch >= 0:
            row = (Path("checkpoint/offsets") / str(batch)).read_text().splitlines()[-1]
            values = json.loads(row)["accept"]
            offsets = [values[str(p)] for p in range(2)]
        print(
            json.dumps(
                dict(
                    time=time.time(),
                    batch=batch,
                    end=end,
                    committed=offsets,
                    lag=sum(end) - sum(offsets),
                )
            ),
            flush=True,
        )
        time.sleep(3)
    consumer.close()
else:
    producer = Producer({**conf, "enable.idempotence": True, "linger.ms": 10})
    hour = int(sys.argv[1])
    stride, rate = [(1000, 0), (450, 20), (18, 600)][hour]
    dt = datetime(2026, 11, 1, hour, tzinfo=timezone.utc)
    key = build_s3_key(dt)
    sample = Path("subset") / key
    sample.parent.mkdir(parents=True, exist_ok=True)
    if not sample.exists():
        with gzip.open(key, "rb") as inp, gzip.GzipFile(str(sample), "wb", mtime=0) as out:
            out.writelines(line for n, line in enumerate(inp) if n % stride == 0)
    start = time.time()
    stats = replay_hour(Disk(), producer, "local", "accept", dt, rate, 1000000, source_key=str(sample))
    stats.update(
        start=start,
        end=time.time(),
        stride=stride,
        target_eps=rate,
        sha256=hashlib.sha256(sample.read_bytes()).hexdigest(),
    )
    Path(f"stage{hour}.json").write_text(json.dumps(stats, indent=2))
