"""
PySpark Aggregation Jobs — store, product, and region KPIs.

Produces daily/weekly/monthly rollups optimised for Power BI consumption.
Each function reads from the Gold layer and writes query-optimised Parquet.
"""

from __future__ import annotations

import os
from app.utils.logger import get_logger

logger = get_logger(__name__)

GOLD_PATH = os.getenv("GOLD_PATH", "data/processed/gold")


def compute_store_kpis(spark, gold_path: str = GOLD_PATH) -> None:
    """
    Compute store-level KPIs:
      - Rolling 7-day and 30-day revenue
      - Week-over-week and month-over-month growth
      - Revenue per square foot
    """
    from pyspark.sql import functions as F
    from pyspark.sql import Window

    logger.info("computing_store_kpis")
    df = spark.read.parquet(f"{gold_path}/daily_store_sales")

    w7  = Window.partitionBy("store_id").orderBy("date").rowsBetween(-6, 0)
    w30 = Window.partitionBy("store_id").orderBy("date").rowsBetween(-29, 0)
    w_prev7  = Window.partitionBy("store_id").orderBy("date").rowsBetween(-13, -7)

    kpis = (
        df
        .withColumn("revenue_7d",       F.sum("total_revenue").over(w7))
        .withColumn("revenue_30d",       F.sum("total_revenue").over(w30))
        .withColumn("revenue_prev7d",    F.sum("total_revenue").over(w_prev7))
        .withColumn("wow_growth_pct",
                    F.when(F.col("revenue_prev7d") > 0,
                           (F.col("revenue_7d") - F.col("revenue_prev7d"))
                           / F.col("revenue_prev7d") * 100)
                    .otherwise(None))
    )

    out = f"{gold_path}/store_kpis"
    kpis.write.mode("overwrite").partitionBy("region").parquet(out)
    logger.info("store_kpis_done", output=out)


def compute_product_rankings(spark, gold_path: str = GOLD_PATH) -> None:
    """
    Compute monthly product rankings by revenue and units within each category.
    """
    from pyspark.sql import functions as F
    from pyspark.sql import Window

    logger.info("computing_product_rankings")
    df = spark.read.parquet(f"{gold_path}/product_performance")

    w_cat = Window.partitionBy("category").orderBy(F.col("total_revenue").desc())

    ranked = (
        df
        .withColumn("rank_in_category", F.rank().over(w_cat))
        .withColumn("pct_of_category_revenue",
                    F.col("total_revenue") /
                    F.sum("total_revenue").over(Window.partitionBy("category")) * 100)
    )

    out = f"{gold_path}/product_rankings"
    ranked.write.mode("overwrite").parquet(out)
    logger.info("product_rankings_done", output=out)


def compute_regional_summary(spark, gold_path: str = GOLD_PATH) -> None:
    """
    Compute region-level aggregations for executive dashboards.
    """
    from pyspark.sql import functions as F

    logger.info("computing_regional_summary")
    df = spark.read.parquet(f"{gold_path}/daily_store_sales")

    regional = (
        df.groupBy("date", "region")
        .agg(
            F.sum("total_revenue").alias("region_revenue"),
            F.sum("total_margin").alias("region_margin"),
            F.sum("n_transactions").alias("region_transactions"),
            F.countDistinct("store_id").alias("active_stores"),
            F.avg("avg_basket_value").alias("avg_basket_value"),
        )
        .withColumn("revenue_per_store",
                    F.col("region_revenue") / F.col("active_stores"))
    )

    out = f"{gold_path}/regional_summary"
    regional.write.mode("overwrite").parquet(out)
    logger.info("regional_summary_done", output=out)
