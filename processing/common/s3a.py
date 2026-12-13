"""Shared S3A configuration helpers for Spark + Iceberg jobs across AWS S3 and S3-compatible stores."""
from __future__ import annotations

import os
from typing import Any


def resolve_s3_endpoint() -> str | None:
    """Return an explicit S3 endpoint override from standard environment variables, if set."""
    for var in ("S3_ENDPOINT", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"):
        val = os.environ.get(var, "").strip()
        if val:
            return val
    return None


def apply_s3a_configs(builder: Any, region: str, *, fast_upload: bool = False) -> Any:
    """Configure Hadoop S3A on a SparkSession.Builder for AWS S3 or custom S3-compatible endpoints."""
    endpoint = resolve_s3_endpoint()
    builder = (
        builder.config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        )
        .config("spark.hadoop.fs.s3a.endpoint", endpoint or f"s3.{region}.amazonaws.com")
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
