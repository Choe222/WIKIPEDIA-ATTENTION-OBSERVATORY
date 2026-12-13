from processing.spark.jobs import stream_pageviews as sp

args = sp.parse_args(
    [
        "--bucket",
        "local",
        "--shuffle-partitions",
        "4",
        "--topic",
        "accept",
        "--max-offsets-per-trigger",
        "5000",
        "--trigger-seconds",
        "15",
    ]
)
spark = sp.create_spark_session("local", "local", "accept", 4, warehouse_uri="file:///data/warehouse")
spark.sparkContext.setLogLevel("WARN")
raise SystemExit(sp.run_stream(spark, args, "file:///data/checkpoint", "accept", "file:///data/stream"))
