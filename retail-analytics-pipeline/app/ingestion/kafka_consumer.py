"""
PySpark Structured Streaming — Kafka POS Consumer.

Reads real-time POS transactions from Kafka, applies schema validation
and deduplication, then writes to Delta Lake (or Parquet for local dev).

Run:
    python -m app.ingestion.kafka_consumer --output data/processed/bronze/
"""

from __future__ import annotations

import argparse
import os

from app.utils.logger import get_logger

logger = get_logger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "pos-transactions")
CHECKPOINT_DIR  = os.getenv("CHECKPOINT_DIR", "data/checkpoints/kafka")
OUTPUT_PATH     = os.getenv("STREAMING_OUTPUT", "data/processed/bronze")

# Transaction schema (matches kafka_producer.py output)
TRANSACTION_SCHEMA = """
    transaction_id STRING,
    store_id       STRING,
    product_id     STRING,
    category       STRING,
    date           STRING,
    timestamp      STRING,
    quantity       INTEGER,
    unit_price     DOUBLE,
    discount_pct   DOUBLE,
    revenue        DOUBLE,
    cost           DOUBLE,
    payment_method STRING,
    is_return      INTEGER,
    region         STRING
"""


def build_streaming_pipeline(
    spark,
    kafka_bootstrap: str = KAFKA_BOOTSTRAP,
    topic:           str = KAFKA_TOPIC,
    output_path:     str = OUTPUT_PATH,
    checkpoint_dir:  str = CHECKPOINT_DIR,
    output_format:   str = "parquet",    # "delta" in production
):
    """
    Build and return a PySpark Structured Streaming query.

    Steps:
      1. Read JSON events from Kafka topic
      2. Parse and validate schema
      3. Deduplicate on transaction_id (watermark 10 min)
      4. Write micro-batches to Delta/Parquet (Bronze layer)
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

    schema = (
        StructType()
        .add("transaction_id", StringType())
        .add("store_id",       StringType())
        .add("product_id",     StringType())
        .add("category",       StringType())
        .add("date",           StringType())
        .add("timestamp",      StringType())
        .add("quantity",       IntegerType())
        .add("unit_price",     DoubleType())
        .add("discount_pct",   DoubleType())
        .add("revenue",        DoubleType())
        .add("cost",           DoubleType())
        .add("payment_method", StringType())
        .add("is_return",      IntegerType())
        .add("region",         StringType())
    )

    # ── Source: Kafka ────────────────────────────────────────────────────
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # ── Parse JSON payload ───────────────────────────────────────────────
    parsed = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_timestamp", F.to_timestamp("timestamp"))
        .withColumn("ingest_timestamp", F.current_timestamp())
        .withColumn("date",  F.to_date("date"))
    )

    # ── Deduplication (watermark + dropDuplicates) ────────────────────────
    deduped = (
        parsed
        .withWatermark("event_timestamp", "10 minutes")
        .dropDuplicates(["transaction_id"])
    )

    # ── Data quality filters ─────────────────────────────────────────────
    valid = (
        deduped
        .filter(F.col("transaction_id").isNotNull())
        .filter(F.col("store_id").isNotNull())
        .filter(F.col("revenue").isNotNull())
    )

    # ── Sink: Delta Lake / Parquet (Bronze) ──────────────────────────────
    query = (
        valid.writeStream
        .format(output_format)
        .option("path", output_path)
        .option("checkpointLocation", checkpoint_dir)
        .partitionBy("region", "date")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    logger.info("streaming_query_started",
                topic=topic, output=output_path, format=output_format)
    return query


def run_streaming(output_path: str = OUTPUT_PATH) -> None:
    """Start the Kafka → Bronze streaming pipeline."""
    try:
        from pyspark.sql import SparkSession
    except ImportError:
        logger.error("pyspark_not_installed", msg="pip install pyspark")
        return

    spark = (
        SparkSession.builder
        .appName("RetailPOS-KafkaConsumer")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    query = build_streaming_pipeline(spark, output_path=output_path)

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
        logger.info("streaming_stopped")
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default=OUTPUT_PATH)
    args = parser.parse_args()
    run_streaming(output_path=args.output)
