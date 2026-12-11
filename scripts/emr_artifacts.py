"""Content-addressed Spark entry points and shared Python modules."""
from __future__ import annotations

import hashlib
import io
from pathlib import Path
import zipfile

PINNED_EMR_RELEASE = "emr-7.8.0"
PINNED_SPARK_VERSION = "3.5.3"
PINNED_ICEBERG_JAR = "/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar"
PINNED_STREAMING_JARS: tuple[str, ...] = (
    f"spark-sql-kafka-0-10_2.12-{PINNED_SPARK_VERSION}.jar",
    f"spark-token-provider-kafka-0-10_2.12-{PINNED_SPARK_VERSION}.jar",
    "kafka-clients-3.4.1.jar",
    "commons-pool2-2.11.1.jar",
)

ENTRY_POINTS = (
    "silver_pageviews.py",
    "gold_attention_metrics.py",
    "stream_pageviews.py",
    "verify_streaming_recovery.py",
    "iceberg_maintenance.py",
    "benchmark_storage_layout.py",
    "benchmark_compute_optimization.py",
)


def build_streaming_spark_submit_params(
    artifact_root_uri: str,
    jars_s3_prefix: str,
    executors: int = 2,
    shuffle_partitions: int = 16,
    iceberg_jar: str = PINNED_ICEBERG_JAR,
) -> str:
    """Build EMR Serverless sparkSubmitParameters using pre-staged S3 JARs (no Maven downloads)."""
    base_jars = jars_s3_prefix.rstrip("/")
    jar_uris = ",".join(f"{base_jars}/{jar}" for jar in PINNED_STREAMING_JARS)
    return " ".join(
        [
            f"--jars {jar_uris}",
            f"--conf spark.jars={iceberg_jar},{jar_uris}",
            f"--py-files {artifact_root_uri.rstrip('/')}/common.zip",
            "--conf spark.driver.cores=4",
            "--conf spark.driver.memory=12g",
            "--conf spark.driver.memoryOverhead=4g",
            "--conf spark.executor.cores=4",
            "--conf spark.executor.memory=12g",
            "--conf spark.executor.memoryOverhead=4g",
            f"--conf spark.executor.instances={int(executors)}",
            "--conf spark.dynamicAllocation.enabled=false",
            f"--conf spark.sql.shuffle.partitions={int(shuffle_partitions)}",
        ]
    )


def build_artifacts(repo_root: Path) -> tuple[str, dict[str, bytes]]:
    files = {name: (repo_root / "processing/spark/jobs" / name).read_bytes()
             for name in ENTRY_POINTS}
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        # Explicit package marker also works on older managed Python runtimes.
        archive.writestr(zipfile.ZipInfo("processing/__init__.py"), b"")
        for path in sorted((repo_root / "processing/common").glob("*.py")):
            info = zipfile.ZipInfo(path.relative_to(repo_root).as_posix())
            archive.writestr(info, path.read_bytes())
    files["common.zip"] = buffer.getvalue()
    digest = hashlib.sha256()
    for name, body in sorted(files.items()):
        digest.update(name.encode() + b"\0" + hashlib.sha256(body).digest())
    return digest.hexdigest(), files


def artifact_root(bucket: str, digest: str) -> str:
    return f"s3://{bucket}/jobs/artifacts/{digest}"


def upload_artifacts(s3_client, bucket: str, repo_root: Path) -> str:
    digest, files = build_artifacts(repo_root)
    for name, body in files.items():
        # Same key always has identical bytes; retries cannot change another run's code.
        s3_client.put_object(Bucket=bucket, Key=f"jobs/artifacts/{digest}/{name}", Body=body)
    return artifact_root(bucket, digest)


def main(argv=None) -> int:
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--repo-root', type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument('--region', default='ap-southeast-2')
    parser.add_argument('--profile', default='')
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)
    if args.dry_run:
        print(artifact_root(args.bucket, build_artifacts(args.repo_root)[0]))
    else:
        import boto3
        session = boto3.Session(profile_name=args.profile or None, region_name=args.region)
        print(upload_artifacts(session.client('s3'), args.bucket, args.repo_root))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
