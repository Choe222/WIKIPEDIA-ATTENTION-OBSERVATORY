"""Shared SparkSession builder, Iceberg retry logic, and Hadoop FS helpers."""
from __future__ import annotations

import logging
import os
import random
import time
from typing import Any, Callable, TypeVar

try:
    from pyspark.sql import SparkSession
except ImportError:  # Allows importing contract helpers in environments without PySpark
    SparkSession = Any  # type: ignore[misc,assignment]

from processing.common.s3a import apply_s3a_configs, resolve_s3_endpoint

_T = TypeVar("_T")
_MODULE_LOGGER = logging.getLogger(__name__)

CONCURRENCY_ERROR_MARKERS: tuple[str, ...] = (
    "CommitFailedException",
    "ValidationException",
    "concurrent",
    "Cannot commit",
    "branch main has changed",
    "Found conflicting files",
    "Failed to commit",
)


def _configure_iceberg_catalog(
    builder: Any,
    catalog_name: str,
    catalog_type: str,
    warehouse_path: str,
    catalog_uri: str | None,
    region: str,
    cache_enabled: bool | None,
) -> Any:
    builder = builder.config(
        f"spark.sql.catalog.{catalog_name}", "org.apache.iceberg.spark.SparkCatalog"
    )
    if cache_enabled is not None:
        builder = builder.config(
            f"spark.sql.catalog.{catalog_name}.cache-enabled",
            "true" if cache_enabled else "false",
        )
    if catalog_type == "hadoop":
        return builder.config(
            f"spark.sql.catalog.{catalog_name}.type", "hadoop"
        ).config(f"spark.sql.catalog.{catalog_name}.warehouse", warehouse_path)

    resolved_uri = (catalog_uri or os.getenv("ICEBERG_CATALOG_URI", "")).strip()
    if not resolved_uri:
        raise ValueError(
            "catalog_type='rest' requires catalog_uri (--catalog-uri or ICEBERG_CATALOG_URI)."
        )
    builder = (
        builder.config(f"spark.sql.catalog.{catalog_name}.type", "rest")
        .config(f"spark.sql.catalog.{catalog_name}.uri", resolved_uri)
        .config(f"spark.sql.catalog.{catalog_name}.warehouse", warehouse_path)
        .config(
            f"spark.sql.catalog.{catalog_name}.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
    )
    endpoint = resolve_s3_endpoint(region)
    if endpoint:
        path_style = os.environ.get("S3_PATH_STYLE_ACCESS", "true").strip() or "true"
        builder = builder.config(
            f"spark.sql.catalog.{catalog_name}.s3.endpoint", endpoint
        ).config(f"spark.sql.catalog.{catalog_name}.s3.path-style-access", path_style)
    return builder


def create_iceberg_spark_session(
    bucket: str,
    region: str,
    app_name: str,
    *,
    catalog_type: str = "hadoop",
    catalog_uri: str | None = None,
    warehouse_prefix: str = "iceberg-warehouse",
    warehouse_uri: str | None = None,
    shuffle_partitions: int | None = None,
    dynamic_partition_overwrite: bool = False,
    cache_enabled: bool | None = False,
    fast_upload: bool = True,
    source_warehouse_prefix: str | None = None,
) -> SparkSession:
    """Create a SparkSession configured for Apache Iceberg (HadoopCatalog or REST Catalog)."""
    if catalog_type not in {"hadoop", "rest"}:
        raise ValueError(
            f"Unsupported catalog_type='{catalog_type}'. Supported types: 'hadoop', 'rest'."
        )

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
    )
    if shuffle_partitions is not None:
        builder = builder.config("spark.sql.shuffle.partitions", str(shuffle_partitions))
    if dynamic_partition_overwrite:
        builder = builder.config("spark.sql.sources.partitionOverwriteMode", "dynamic")

    warehouse_path = warehouse_uri or f"s3a://{bucket}/{warehouse_prefix}"
    builder = _configure_iceberg_catalog(
        builder,
        "lakehouse",
        catalog_type,
        warehouse_path,
        catalog_uri,
        region,
        cache_enabled,
    )

    has_cross_source = bool(
        source_warehouse_prefix and source_warehouse_prefix.strip("/") != warehouse_prefix.strip("/")
    )
    if has_cross_source and source_warehouse_prefix is not None:
        src_path = f"s3a://{bucket}/{source_warehouse_prefix.strip('/')}"
        builder = _configure_iceberg_catalog(
            builder,
            "source_lakehouse",
            catalog_type,
            src_path,
            catalog_uri,
            region,
            False,
        )

    if warehouse_path.startswith("s3a://") or has_cross_source:
        builder = apply_s3a_configs(builder, region, fast_upload=fast_upload)
    return builder.getOrCreate()


def is_iceberg_concurrency_conflict(exc: BaseException) -> bool:
    """Return True if an exception chain indicates an Iceberg commit concurrency conflict."""
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        text = f"{type(cur).__name__}: {cur}".lower()
        if any(marker.lower() in text for marker in CONCURRENCY_ERROR_MARKERS):
            return True
        cur = cur.__cause__ or cur.__context__
    return False


def run_with_iceberg_retry(
    fn: Callable[[], _T],
    max_retries: int = 3,
    base_delay: float = 0.5,
    logger: logging.Logger | None = None,
) -> _T:
    """Execute an Iceberg write with bounded jittered exponential backoff on commit conflicts."""
    log = logger or _MODULE_LOGGER
    attempt = 0
    while True:
        try:
            return fn()
        except Exception as exc:
            if attempt >= max_retries or not is_iceberg_concurrency_conflict(exc):
                raise
            delay = base_delay * (2**attempt) + random.uniform(0.0, 0.25)
            log.warning(
                "Iceberg commit conflict on attempt %d/%d (%s); retrying in %.2fs",
                attempt + 1,
                max_retries + 1,
                type(exc).__name__,
                delay,
            )
            time.sleep(delay)
            attempt += 1


def write_text_hadoop_fs(spark: Any, uri: str, content: str) -> None:
    """Write UTF-8 text atomically to S3/S3A or local FS via Spark's Hadoop FileSystem."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(hconf)
    parent = path.getParent()
    if parent is not None and not fs.exists(parent):
        fs.mkdirs(parent)
    out = fs.create(path, True)
    try:
        out.write(content.encode("utf-8"))
    finally:
        out.close()
