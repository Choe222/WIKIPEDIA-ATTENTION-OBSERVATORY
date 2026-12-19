"""Shared S3-compatible Object Storage, endpoint, and boto3 helpers."""
from __future__ import annotations

from datetime import datetime
import os
from pathlib import Path
from typing import Any


def resolve_s3_endpoint(region: str | None = None) -> str | None:
    """Return an explicit S3 endpoint override, or the Linode Object Storage endpoint for ``region``."""
    for var in ("S3_ENDPOINT", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"):
        val = os.environ.get(var, "").strip()
        if val:
            return val
    if region and region.strip():
        return f"https://{region.strip()}.linodeobjects.com"
    return None


def build_s3_key(ts: datetime, prefix: str = "raw/pageviews") -> str:
    """Build a Hive-partitioned S3 object key for a UTC hour."""
    filename = f"pageviews-{ts.strftime('%Y%m%d-%H')}0000.gz"
    return (
        f"{prefix}/year={ts.strftime('%Y')}/month={ts.strftime('%m')}"
        f"/day={ts.strftime('%d')}/hour={ts.strftime('%H')}/{filename}"
    )


def is_s3_not_found_error(exc: BaseException) -> bool:
    """Return True if a boto3/S3 exception indicates a missing object/key (404 / NoSuchKey)."""
    resp = getattr(exc, "response", None)
    if isinstance(resp, dict):
        status = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = str(resp.get("Error", {}).get("Code", ""))
        if status == 404 or code in {"404", "NoSuchKey", "NotFound"}:
            return True
    msg = str(exc).lower()
    return "nosuchkey" in msg or "404" in msg


def is_s3_precondition_error(exc: BaseException) -> bool:
    """Return True if a boto3/S3 exception indicates an ETag / conditional write conflict (409/412)."""
    resp = getattr(exc, "response", None)
    if isinstance(resp, dict):
        status = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
        code = str(resp.get("Error", {}).get("Code", ""))
        if status in {409, 412} or code in {
            "PreconditionFailed",
            "ConditionalRequestConflict",
            "ConditionalRequestFailed",
            "412",
            "409",
        }:
            return True
    msg = str(exc).lower()
    return "precondition" in msg or "412" in msg or "conditional" in msg


def _read_optional_key_file(kind: str) -> str | None:
    env_var = "S3_ACCESS_KEY_FILE" if kind == "access" else "S3_SECRET_KEY_FILE"
    raw_path = os.getenv(env_var, "").strip()
    if not raw_path:
        return None
    return Path(raw_path).read_text(encoding="utf-8").strip()


def create_s3_client(
    region: str,
    endpoint: str | None = None,
    *,
    connect_timeout: int = 10,
    read_timeout: int = 60,
    max_attempts: int = 3,
    path_style: bool = True,
):
    """Build a boto3 S3 client targeting the explicit/Linode endpoint and optional key files."""
    import boto3
    from botocore.config import Config

    cfg_kwargs: dict[str, Any] = {
        "connect_timeout": connect_timeout,
        "read_timeout": read_timeout,
        "retries": {"max_attempts": max_attempts},
    }
    if path_style:
        cfg_kwargs["s3"] = {"addressing_style": "path"}
    kwargs: dict[str, Any] = {
        "region_name": region,
        "endpoint_url": endpoint or resolve_s3_endpoint(region),
        "config": Config(**cfg_kwargs),
    }
    ak = _read_optional_key_file("access")
    sk = _read_optional_key_file("secret")
    if ak and sk:
        kwargs["aws_access_key_id"] = ak
        kwargs["aws_secret_access_key"] = sk
    return boto3.client("s3", **kwargs)


def apply_s3a_configs(builder: Any, region: str, *, fast_upload: bool = False) -> Any:
    """Configure Hadoop S3A on a SparkSession.Builder for S3-compatible endpoints."""
    endpoint = resolve_s3_endpoint(region)
    builder = (
        builder.config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        )
        .config("spark.hadoop.fs.s3a.endpoint", endpoint or f"https://{region}.linodeobjects.com")
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
    )
    if endpoint:
        path_style = os.environ.get("S3_PATH_STYLE_ACCESS", "true").strip() or "true"
        builder = builder.config("spark.hadoop.fs.s3a.path.style.access", path_style)
        ssl_flag = os.environ.get("S3_CONNECTION_SSL_ENABLED", "").strip().lower()
        if ssl_flag in ("true", "false"):
            builder = builder.config("spark.hadoop.fs.s3a.connection.ssl.enabled", ssl_flag)
        elif endpoint.lower().startswith("http://"):
            builder = builder.config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    if fast_upload:
        builder = builder.config("spark.hadoop.fs.s3a.fast.upload", "true")
    return builder
