"""
PySpark Batch ETL — Bronze → Silver → Gold Medallion Architecture.

Bronze: Raw ingested data (schema-validated, deduplicated)
Silver: Cleaned, enriched, joined with product/store metadata
Gold:   Aggregated KPI tables ready for BI consumption

Run:
    python -m app.transform.spark_etl
    python -m app.transform.spark_etl --input data/sample/ --output data/processed/
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from app.utils.logger import get_logger

logger = get_logger(__name__)


def get_spark_session(app_name: str = "RetailETL"):
    """Create or reuse a SparkSession with Delta Lake support."""
    try:
        from pyspark.sql import SparkSession
        spark = (
            SparkSession.builder
            .appName(app_name)
            .master("local[*]")
            .config("spark.driver.memory", "4g")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")
        return spark
    except ImportError:
        logger.error("pyspark_not_installed", msg="pip install pyspark")
        raise


def run_bronze_layer(spark, input_dir: str, output_dir: str) -> None:
    """
    Bronze layer: ingest raw CSV/Parquet, validate schema, deduplicate.
    """
    from pyspark.sql import functions as F

    logger.info("bronze_layer_start", input=input_dir)

    txns = spark.read.option("header", "true").option("inferSchema", "true") \
               .csv(f"{input_dir}/transactions.csv")

    # Standardise types and add metadata columns
    bronze = (
        txns
        .withColumn("date",            F.to_date("date"))
        .withColumn("timestamp",       F.to_timestamp("timestamp"))
        .withColumn("revenue",         F.col("revenue").cast("double"))
        .withColumn("cost",            F.col("cost").cast("double"))
        .withColumn("quantity",        F.col("quantity").cast("integer"))
        .withColumn("discount_pct",    F.col("discount_pct").cast("double"))
        .withColumn("ingest_ts",       F.current_timestamp())
        .withColumn("source_file",     F.lit(f"{input_dir}/transactions.csv"))
        .dropDuplicates(["transaction_id"])
        .filter(F.col("transaction_id").isNotNull())
        .filter(F.col("revenue").isNotNull())
    )

    out_path = f"{output_dir}/bronze/transactions"
    bronze.write.mode("overwrite").partitionBy("region", "date").parquet(out_path)
    count = bronze.count()
    logger.info("bronze_layer_complete", rows=count, output=out_path)


def run_silver_layer(spark, input_dir: str, output_dir: str) -> None:
    """
    Silver layer: join with products/stores, enrich with margin and KPIs.
    """
    from pyspark.sql import functions as F

    logger.info("silver_layer_start")

    # Load bronze + reference data
    bronze   = spark.read.parquet(f"{output_dir}/bronze/transactions")
    products = spark.read.option("header", "true").option("inferSchema", "true") \
                   .csv(f"{input_dir}/products.csv")
    stores   = spark.read.option("header", "true").option("inferSchema", "true") \
                   .csv(f"{input_dir}/stores.csv")

    # Join and enrich
    silver = (
        bronze
        .join(products.select("product_id", "product_name", "brand", "cost_price"),
              on="product_id", how="left")
        .join(stores.select("store_id", "store_name", "tier", "sq_footage", "region"),
              on="store_id", how="left")
        .withColumn("gross_margin",      F.col("revenue") - F.col("cost"))
        .withColumn("margin_pct",        F.when(F.col("revenue") != 0,
                                            F.col("gross_margin") / F.col("revenue"))
                                          .otherwise(0.0))
        .withColumn("basket_value",      F.col("unit_price") * F.col("quantity"))
        .withColumn("year",              F.year("date"))
        .withColumn("month",             F.month("date"))
        .withColumn("week_of_year",      F.weekofyear("date"))
        .withColumn("day_of_week",       F.dayofweek("date"))
        .withColumn("is_weekend",        (F.dayofweek("date").isin(1, 7)).cast("integer"))
        .withColumn("is_return_flag",    F.col("is_return").cast("boolean"))
        # Data quality flag
        .withColumn("dq_passed",
                    (F.col("revenue").isNotNull()) &
                    (F.col("store_id").isNotNull()) &
                    (F.col("product_id").isNotNull()))
    )

    out_path = f"{output_dir}/silver/transactions_enriched"
    silver.write.mode("overwrite").partitionBy("year", "month").parquet(out_path)
    logger.info("silver_layer_complete", rows=silver.count(), output=out_path)


def run_gold_layer(spark, output_dir: str) -> None:
    """
    Gold layer: pre-aggregated KPI tables for BI/API consumption.
    """
    from pyspark.sql import functions as F

    logger.info("gold_layer_start")
    silver = spark.read.parquet(f"{output_dir}/silver/transactions_enriched") \
                  .filter(F.col("is_return_flag") == False)  # noqa: E712

    # ── Daily store sales ────────────────────────────────────────────────
    daily_store = (
        silver.groupBy("date", "store_id", "store_name", "region", "tier")
        .agg(
            F.sum("revenue").alias("total_revenue"),
            F.sum("cost").alias("total_cost"),
            F.sum("gross_margin").alias("total_margin"),
            F.count("transaction_id").alias("n_transactions"),
            F.countDistinct("product_id").alias("n_unique_products"),
            F.avg("basket_value").alias("avg_basket_value"),
            F.avg("margin_pct").alias("avg_margin_pct"),
        )
        .withColumn("revenue_per_transaction",
                    F.col("total_revenue") / F.col("n_transactions"))
    )
    daily_store.write.mode("overwrite").partitionBy("region") \
        .parquet(f"{output_dir}/gold/daily_store_sales")

    # ── Category performance ─────────────────────────────────────────────
    category_perf = (
        silver.groupBy("date", "category", "region")
        .agg(
            F.sum("revenue").alias("revenue"),
            F.sum("quantity").alias("units_sold"),
            F.avg("margin_pct").alias("avg_margin_pct"),
            F.count("transaction_id").alias("n_transactions"),
        )
    )
    category_perf.write.mode("overwrite") \
        .parquet(f"{output_dir}/gold/category_performance")

    # ── Top products ─────────────────────────────────────────────────────
    product_perf = (
        silver.groupBy("product_id", "product_name", "category", "brand")
        .agg(
            F.sum("revenue").alias("total_revenue"),
            F.sum("quantity").alias("total_units"),
            F.avg("margin_pct").alias("avg_margin_pct"),
            F.countDistinct("store_id").alias("stores_sold_in"),
        )
        .orderBy(F.col("total_revenue").desc())
    )
    product_perf.write.mode("overwrite") \
        .parquet(f"{output_dir}/gold/product_performance")

    logger.info("gold_layer_complete", output=output_dir)


def run_full_etl(input_dir: str = "data/sample", output_dir: str = "data/processed") -> None:
    """Run the full Bronze → Silver → Gold ETL pipeline."""
    spark = get_spark_session()
    try:
        run_bronze_layer(spark, input_dir, output_dir)
        run_silver_layer(spark, input_dir, output_dir)
        run_gold_layer(spark, output_dir)
        logger.info("full_etl_complete", input=input_dir, output=output_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--input",  default="data/sample")
    parser.add_argument("--output", default="data/processed")
    args = parser.parse_args()
    run_full_etl(input_dir=args.input, output_dir=args.output)
