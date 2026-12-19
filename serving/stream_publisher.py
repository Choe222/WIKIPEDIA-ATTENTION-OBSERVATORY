#!/usr/bin/env python3
"""60-second coalescing ClickHouse publisher coordinator for active streaming sessions."""
from __future__ import annotations

import argparse
from collections import deque
import json
import logging
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any, Callable

import boto3
import clickhouse_connect

try:
    from processing.common.s3a import resolve_s3_endpoint
    from serving.load_clickhouse import (
        load_stream_manifest,
        publish_stream_generation_atomically,
    )
except ImportError:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from processing.common.s3a import resolve_s3_endpoint  # type: ignore[no-redef]
    from load_clickhouse import (  # type: ignore[no-redef]
        load_stream_manifest,
        publish_stream_generation_atomically,
    )

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


def _extract_stream_snapshots(manifest: dict[str, Any]) -> dict[str, int]:
    tables = manifest.get("tables") or {}
    return {
        k: int(v["snapshot_id"])
        for k, v in tables.items()
        if isinstance(v, dict) and isinstance(v.get("snapshot_id"), int)
    }


class StreamPublisherCoordinator:
    """Single-flight, coalescing publisher that turns unchanged snapshots into no-ops."""

    def __init__(
        self,
        *,
        manifest_loader: Callable[[], dict[str, Any] | None],
        publish_fn: Callable[[dict[str, Any]], dict[str, Any]],
    ) -> None:
        self._manifest_loader = manifest_loader
        self._publish_fn = publish_fn
        self._state_lock = threading.Lock()
        self._in_flight = False
        self._pending_manifest: dict[str, Any] | None = None
        self._last_snapshots: dict[str, int] | None = None
        self._last_session_id: str | None = None
        self._last_pin_sync_ok: bool = True
        self.history: deque[dict[str, Any]] = deque(maxlen=200)

    def submit_or_coalesce(self, manifest: dict[str, Any]) -> dict[str, Any]:
        """Run one load at a time; coalesce newer pending manifests while a load is active."""
        with self._state_lock:
            self._pending_manifest = manifest
            if self._in_flight:
                res = {
                    "status": "coalesced",
                    "run_id": manifest.get("run_id"),
                }
                self.history.append(res)
                return res
            self._in_flight = True

        last_res: dict[str, Any] = {"status": "noop"}
        try:
            while True:
                with self._state_lock:
                    current = self._pending_manifest
                    self._pending_manifest = None
                    if current is None:
                        self._in_flight = False
                        return last_res
                    snaps = _extract_stream_snapshots(current)
                    sess_id = str(current.get("session_id") or "")
                    if (
                        self._last_snapshots is not None
                        and self._last_session_id == sess_id
                        and snaps == self._last_snapshots
                        and self._last_pin_sync_ok
                    ):
                        last_res = {
                            "status": "noop",
                            "reason": "unchanged_snapshots",
                            "run_id": current.get("run_id"),
                            "session_id": sess_id,
                            "snapshots": snaps,
                            "load_rows": 0,
                        }
                        self.history.append(last_res)
                        continue

                last_res = self._publish_fn(current)
                with self._state_lock:
                    if last_res.get("status") in ("committed", "noop"):
                        self._last_snapshots = _extract_stream_snapshots(current)
                        self._last_session_id = str(current.get("session_id") or "")
                        self._last_pin_sync_ok = last_res.get("pin_sync_status") != "failed"
                    self.history.append(last_res)
        except BaseException:
            with self._state_lock:
                self._in_flight = False
            raise

    def poll_once(self) -> dict[str, Any]:
        manifest = self._manifest_loader()
        if manifest is None:
            res = {"status": "noop", "reason": "no_manifest", "load_rows": 0}
            self.history.append(res)
            return res
        return self.submit_or_coalesce(manifest)

    def run_loop(
        self,
        *,
        poll_interval_seconds: float = 60.0,
        max_iterations: int | None = None,
        stop_event: threading.Event | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        iteration = 0
        while True:
            if stop_event is not None and stop_event.is_set():
                break
            outcome = self.poll_once()
            if max_iterations is not None:
                results.append(outcome)
            iteration += 1
            if max_iterations is not None and iteration >= max_iterations:
                break
            if stop_event is not None:
                if stop_event.wait(poll_interval_seconds):
                    break
            else:
                sleep_fn(poll_interval_seconds)
        return results


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--region", default="sg-sin-1")
    parser.add_argument("--session-id", default="default")
    parser.add_argument("--manifest-uri", default="")
    parser.add_argument("--catalog-type", choices=["hadoop", "rest"], default="hadoop")
    parser.add_argument(
        "--catalog-uri",
        default=os.getenv("ICEBERG_CATALOG_URI", ""),
        help="Iceberg REST catalog endpoint URI (required when --catalog-type=rest)",
    )
    parser.add_argument("--warehouse-prefix", default="iceberg-warehouse")
    parser.add_argument("--ch-host", default=os.getenv("CH_HOST", "clickhouse"))
    parser.add_argument("--ch-port", type=int, default=int(os.getenv("CH_PORT", "8123")))
    parser.add_argument("--ch-user", default=os.getenv("CH_USER", "wiki_obs"))
    parser.add_argument("--ch-password", default=os.getenv("CH_PASSWORD", ""))
    parser.add_argument("--ch-db", default=os.getenv("CH_DB", "wiki_obs"))
    parser.add_argument("--poll-interval", type=float, default=60.0)
    parser.add_argument("--once", action="store_true", help="Poll once and exit")
    parser.add_argument(
        "--lock-prefix",
        default="",
        help="Optional S3 prefix for publisher lock files (defaults to {warehouse_prefix}/locks)",
    )
    parser.add_argument(
        "--pin-prefix",
        default="",
        help="Optional S3 prefix for stream_active_pins.json (defaults to {warehouse_prefix}/manifests/serving)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    endpoint_url = resolve_s3_endpoint(args.region)
    s3_client = boto3.client("s3", region_name=args.region, endpoint_url=endpoint_url)
    ch_client = clickhouse_connect.get_client(
        host=args.ch_host,
        port=args.ch_port,
        username=args.ch_user,
        password=args.ch_password,
        database=args.ch_db,
    )
    expected_root = f"s3://{args.bucket}/{args.warehouse_prefix.strip('/')}"

    coord = StreamPublisherCoordinator(
        manifest_loader=lambda: load_stream_manifest(
            s3_client=s3_client,
            bucket=args.bucket,
            warehouse_prefix=args.warehouse_prefix,
            manifest_uri=args.manifest_uri,
            session_id=args.session_id,
            expected_catalog_type=args.catalog_type,
            expected_warehouse_root=expected_root,
            expected_session_id=args.session_id,
        ),
        publish_fn=lambda manifest: publish_stream_generation_atomically(
            s3_client=s3_client,
            ch_client=ch_client,
            bucket=args.bucket,
            region=args.region,
            manifest=manifest,
            database=args.ch_db,
            catalog_type=args.catalog_type,
            warehouse_prefix=args.warehouse_prefix,
            manifest_uri=args.manifest_uri,
            lock_prefix=args.lock_prefix,
            pin_prefix=args.pin_prefix,
            catalog_uri=args.catalog_uri or None,
        ),
    )
    try:
        if args.once:
            print(json.dumps(coord.poll_once(), indent=2, sort_keys=True, default=str))
            return 0
        coord.run_loop(poll_interval_seconds=args.poll_interval)
        return 0
    finally:
        ch_client.close()


if __name__ == "__main__":
    raise SystemExit(main())
