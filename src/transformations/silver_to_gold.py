"""Aggregate Silver Delta tables into business-ready Gold Delta tables."""

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.utilities.spark_session import (
    GOLD_DIR,
    SILVER_DIR,
    create_spark_session,
    get_logger,
)

logger = get_logger("transformations.gold")

EXCLUDED_REVENUE_STATUSES = ("Cancelled", "Returned")


def write_gold_table(
    spark: SparkSession, df: DataFrame, table_name: str
) -> int:
    """Write and compact a Gold Delta table."""
    target_path: Path = GOLD_DIR / table_name
    path_str = str(target_path)

    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        path_str
    )
    DeltaTable.forPath(spark, path_str).optimize().executeCompaction()

    row_count = df.count()
    logger.info("Gold '%s': wrote %d rows to %s.", table_name, row_count, target_path)
    return row_count


def build_daily_revenue(orders_df: DataFrame) -> DataFrame:
    """Aggregate daily revenue, order volume, and profit metrics."""
    is_recognized = ~F.col("status").isin(*EXCLUDED_REVENUE_STATUSES)
    return (
        orders_df.groupBy("order_date", "order_month")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum(F.when(is_recognized, 1).otherwise(0)).alias("fulfilled_orders"),
            F.sum(F.when(is_recognized, F.col("quantity")).otherwise(0)).alias(
                "total_units"
            ),
            F.round(
                F.sum(F.when(is_recognized, F.col("gross_amount")).otherwise(0.0)), 2
            ).alias("gross_revenue"),
            F.round(
                F.sum(F.when(is_recognized, F.col("net_amount")).otherwise(0.0)), 2
            ).alias("net_revenue"),
            F.round(
                F.sum(F.when(is_recognized, F.col("profit_amount")).otherwise(0.0)), 2
            ).alias("total_profit"),
        )
        .withColumn(
            "avg_order_value",
            F.when(
                F.col("fulfilled_orders") > 0,
                F.round(F.col("net_revenue") / F.col("fulfilled_orders"), 2),
            ).otherwise(0.0),
        )
        .orderBy("order_date")
    )


def build_category_sales(orders_df: DataFrame) -> DataFrame:
    """Aggregate sales and profit performance by product category."""
    active_orders = orders_df.filter(~F.col("status").isin(*EXCLUDED_REVENUE_STATUSES))
    return (
        active_orders.groupBy("category", "sub_category")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("net_amount"), 2).alias("net_revenue"),
            F.round(F.sum("profit_amount"), 2).alias("total_profit"),
            F.round(F.avg("discount_rate") * 100, 2).alias("avg_discount_pct"),
        )
        .withColumn(
            "profit_margin_pct",
            F.when(
                F.col("net_revenue") > 0,
                F.round((F.col("total_profit") / F.col("net_revenue")) * 100, 2),
            ).otherwise(0.0),
        )
        .orderBy(F.col("net_revenue").desc())
    )


def build_customer_ltv(orders_df: DataFrame) -> DataFrame:
    """Aggregate customer lifetime value and order recency/frequency metrics."""
    active_orders = orders_df.filter(~F.col("status").isin(*EXCLUDED_REVENUE_STATUSES))
    return (
        active_orders.groupBy(
            "customer_id", "customer_name", "city", "state", "segment"
        )
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("net_amount"), 2).alias("lifetime_revenue"),
            F.round(F.sum("profit_amount"), 2).alias("lifetime_profit"),
            F.round(F.avg("net_amount"), 2).alias("avg_order_value"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date"),
        )
        .orderBy(F.col("lifetime_revenue").desc())
    )


def transform_silver_to_gold() -> None:
    """Build curated Gold layer Delta tables from Silver layer datasets."""
    logger.info("Starting Silver-to-Gold transformation.")
    spark = create_spark_session("SilverToGold")
    try:
        silver_orders = spark.read.format("delta").load(str(SILVER_DIR / "orders")).cache()

        daily_revenue_df = build_daily_revenue(silver_orders)
        category_sales_df = build_category_sales(silver_orders)
        customer_ltv_df = build_customer_ltv(silver_orders)

        write_gold_table(spark, daily_revenue_df, "daily_revenue")
        write_gold_table(spark, category_sales_df, "category_sales")
        write_gold_table(spark, customer_ltv_df, "customer_ltv")

        silver_orders.unpersist()
        logger.info("Silver-to-Gold transformation completed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    transform_silver_to_gold()

