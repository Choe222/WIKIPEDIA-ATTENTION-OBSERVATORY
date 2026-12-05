from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import DataFrame, SparkSession, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)


class MetricsListener(StreamingQueryListener):
    """Log micro-batch throughput and latency metrics for streaming rate benchmarks."""

    def onQueryStarted(self, event):
        logger.info("STREAM STARTED id=%s run_id=%s", event.id, event.runId)

    def onQueryProgress(self, event):
        p = event.progress
        logger.info(
            "STREAM METRICS batch=%s input_rows=%s input_rps=%.1f processed_rps=%.1f duration_ms=%s",
            p.batchId,
            p.numInputRows,
            p.inputRowsPerSecond or 0.0,
            p.processedRowsPerSecond or 0.0,
            p.batchDuration,
        )

    def onQueryTerminated(self, event):
        logger.info("STREAM TERMINATED id=%s exception=%s", event.id, event.exception)


def create_spark_session(
    bucket: str,
    region: str,
    app_name: str,
    shuffle_partitions: int = 8,
) -> SparkSession:
    """Create a SparkSession configured for Iceberg and S3A checkpointing."""
    warehouse_path = f"s3a://{bucket}/iceberg-warehouse"
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", warehouse_path)
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        )
        .config("spark.hadoop.fs.s3a.endpoint", f"s3.{region}.amazonaws.com")
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config("spark.hadoop.fs.s3a.fast.upload", "true")
        .getOrCreate()
    )


def ensure_streaming_table(spark: SparkSession, table_name: str) -> None:
    """Create the Iceberg streaming namespace and target table if absent."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.streaming")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            event_hour   TIMESTAMP,
            language     STRING,
            page_title   STRING,
            view_count   BIGINT,
            batch_id     BIGINT,
            updated_at   TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(event_hour), language)
        TBLPROPERTIES (
            'format-version' = '2',
            'write.format.default' = 'parquet',
            'write.parquet.compression-codec' = 'zstd'
        )
        """
    )


def make_upsert_writer(table_name: str):
    """Return a foreachBatch function that atomically merges micro-batch aggregates into Iceberg."""

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.persist()
        try:
            if batch_df.isEmpty():
                return

            enriched = batch_df.withColumn("batch_id", F.lit(batch_id)).withColumn(
                "updated_at", F.current_timestamp()
            )
            enriched.createOrReplaceTempView("micro_batch_updates")

            batch_df.sparkSession.sql(
                f"""
                MERGE INTO {table_name} AS target
                USING micro_batch_updates AS source
                ON target.event_hour = source.event_hour
                   AND target.language = source.language
                   AND target.page_title = source.page_title
                WHEN MATCHED THEN UPDATE SET
                    target.view_count = source.view_count,
                    target.batch_id = source.batch_id,
                    target.updated_at = source.updated_at
                WHEN NOT MATCHED THEN INSERT (
                    event_hour, language, page_title, view_count, batch_id, updated_at
                ) VALUES (
                    source.event_hour, source.language, source.page_title,
                    source.view_count, source.batch_id, source.updated_at
                )
                """
            )
        finally:
            batch_df.unpersist()

    return write_batch

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Consume replayed Wikimedia pageviews from Kafka into Iceberg via Structured Streaming."
    )
    parser.add_argument("--bucket", required=True, help="S3 lakehouse bucket name")
    parser.add_argument("--region", default="ap-southeast-2", help="AWS region")
    parser.add_argument("--bootstrap-servers", default="kafka:9092", help="Kafka bootstrap servers")
    parser.add_argument("--topic", default="wiki.pageviews.raw", help="Source Kafka topic")
    parser.add_argument(
        "--table",
        default="lakehouse.streaming.pageviews_hourly",
        help="Target Iceberg streaming table",
    )
    parser.add_argument(
        "--checkpoint-name",
        default="default",
        help="Subdirectory under s3a://<bucket>/checkpoints/stream_pageviews/",
    )
    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=10,
        help="Micro-batch trigger interval in seconds",
    )
    parser.add_argument(
        "--max-offsets-per-trigger",
        type=int,
        default=50000,
        help="Maximum Kafka records processed per micro-batch",
    )
    parser.add_argument(
        "--shuffle-partitions",
        type=int,
        default=8,
        help="Spark SQL shuffle partitions (controls streaming state store partitions)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.shuffle_partitions < 1:
        logger.error("--shuffle-partitions must be at least 1")
        return 2

    spark = create_spark_session(
        bucket=args.bucket,
        region=args.region,
        app_name="wiki-obs-stream-pageviews",
        shuffle_partitions=args.shuffle_partitions,
    )
    spark.streams.addListener(MetricsListener())
    ensure_streaming_table(spark, args.table)

    payload_schema = T.StructType(
        [
            T.StructField("event_hour", T.StringType(), nullable=False),
            T.StructField("language", T.StringType(), nullable=False),
            T.StructField("platform", T.StringType(), nullable=False),
            T.StructField("page_title", T.StringType(), nullable=False),
            T.StructField("view_count", T.LongType(), nullable=False),
            T.StructField("emitted_at", T.StringType(), nullable=True),
        ]
    )

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw_stream.select(
            F.from_json(F.col("value").cast("string"), payload_schema).alias("data")
        )
        .select("data.*")
        .withColumn("event_hour", F.to_timestamp("event_hour"))
        .filter(
            F.col("event_hour").isNotNull()
            & F.col("page_title").isNotNull()
            & (F.col("view_count") > 0)
        )
    )

    aggregated = (
        parsed.withWatermark("event_hour", "2 hours")
        .groupBy("event_hour", "language", "page_title")
        .agg(F.sum("view_count").alias("view_count"))
    )

    checkpoint_path = (
        f"s3a://{args.bucket}/checkpoints/stream_pageviews/{args.checkpoint_name}"
    )

    query = (
        aggregated.writeStream.outputMode("update")
        .foreachBatch(make_upsert_writer(args.table))
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime=f"{args.trigger_seconds} seconds")
        .start()
    )

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Stopping streaming query gracefully...")
        query.stop()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
