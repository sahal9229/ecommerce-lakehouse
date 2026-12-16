"""Transform Bronze Delta tables into cleaned, deduplicated, enriched Silver Delta tables."""

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.utilities.spark_session import (
    BRONZE_DIR,
    SILVER_DIR,
    create_spark_session,
    get_logger,
)

logger = get_logger("transformations.silver")


def deduplicate_latest(df: DataFrame, key_col: str) -> DataFrame:
    """Keep the most recently ingested record per primary key."""
    window = Window.partitionBy(key_col).orderBy(
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file").desc_nulls_last(),
    )
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def upsert_delta_table(
    spark: SparkSession,
    df: DataFrame,
    target_path: Path,
    key_col: str,
    partition_by: list[str] | None = None,
) -> None:
    """Create a Silver Delta table or MERGE (upsert) changes by primary key."""
    path_str = str(target_path)
    if DeltaTable.isDeltaTable(spark, path_str):
        delta_table = DeltaTable.forPath(spark, path_str)
        (
            delta_table.alias("target")
            .merge(df.alias("source"), f"target.{key_col} = source.{key_col}")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info("Merged updates into Silver table %s.", target_path.name)
    else:
        writer = df.write.format("delta").mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(path_str)
        logger.info("Created Silver table %s.", target_path.name)

    DeltaTable.forPath(spark, path_str).optimize().executeCompaction()


def clean_customers(spark: SparkSession) -> DataFrame:
    """Clean and standardize the Bronze customers dataset."""
    raw_df = spark.read.format("delta").load(str(BRONZE_DIR / "customers"))
    cleaned_df = (
        raw_df.filter(F.col("customer_id").isNotNull())
        .withColumn("customer_name", F.initcap(F.trim("customer_name")))
        .withColumn("email", F.lower(F.trim("email")))
        .withColumn("city", F.initcap(F.trim("city")))
        .withColumn("state", F.initcap(F.trim("state")))
        .withColumn("segment", F.initcap(F.trim("segment")))
        .withColumn("signup_date", F.to_date("signup_date", "yyyy-MM-dd"))
    )
    deduped_df = deduplicate_latest(cleaned_df, "customer_id").select(
        "customer_id",
        "customer_name",
        "email",
        "city",
        "state",
        "segment",
        "signup_date",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    return deduped_df


def clean_products(spark: SparkSession) -> DataFrame:
    """Clean and standardize the Bronze products dataset."""
    raw_df = spark.read.format("delta").load(str(BRONZE_DIR / "products"))
    cleaned_df = (
        raw_df.filter(
            F.col("product_id").isNotNull()
            & (F.col("unit_price") > 0)
            & (F.col("cost_price") >= 0)
        )
        .withColumn("product_name", F.trim("product_name"))
        .withColumn("category", F.initcap(F.trim("category")))
        .withColumn("sub_category", F.initcap(F.trim("sub_category")))
        .withColumn("unit_price", F.round("unit_price", 2))
        .withColumn("cost_price", F.round("cost_price", 2))
    )
    deduped_df = deduplicate_latest(cleaned_df, "product_id").select(
        "product_id",
        "product_name",
        "category",
        "sub_category",
        "unit_price",
        "cost_price",
        F.current_timestamp().alias("_silver_updated_at"),
    )
    return deduped_df


def clean_and_enrich_orders(
    spark: SparkSession, customers_df: DataFrame, products_df: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Validate, deduplicate, and enrich orders; return (valid_orders, quarantine_orders)."""
    raw_df = spark.read.format("delta").load(str(BRONZE_DIR / "orders"))
    parsed_df = (
        raw_df.withColumn("order_date", F.to_date("order_date", "yyyy-MM-dd"))
        .withColumn("status", F.initcap(F.trim("status")))
        .withColumn("payment_method", F.trim("payment_method"))
    )

    valid_condition = (
        F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("product_id").isNotNull()
        & F.col("order_date").isNotNull()
        & (F.col("quantity") > 0)
        & (F.col("unit_price") > 0)
        & (F.col("discount_rate") >= 0)
        & (F.col("discount_rate") < 1)
    )

    quarantine_df = parsed_df.filter(~valid_condition).withColumn(
        "_quarantined_at", F.current_timestamp()
    )
    valid_df = deduplicate_latest(parsed_df.filter(valid_condition), "order_id")

    cust_lookup = customers_df.select(
        "customer_id", "customer_name", "city", "state", "segment"
    )
    prod_lookup = products_df.select(
        "product_id", "product_name", "category", "sub_category", "cost_price"
    )

    enriched_df = (
        valid_df.join(cust_lookup, on="customer_id", how="left")
        .join(prod_lookup, on="product_id", how="left")
        .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn(
            "discount_amount",
            F.round(F.col("gross_amount") * F.col("discount_rate"), 2),
        )
        .withColumn(
            "net_amount",
            F.round(F.col("gross_amount") - F.col("discount_amount"), 2),
        )
        .withColumn(
            "profit_amount",
            F.round(
                F.col("net_amount")
                - (F.col("quantity") * F.coalesce(F.col("cost_price"), F.lit(0.0))),
                2,
            ),
        )
        .withColumn("order_year", F.year("order_date"))
        .withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "order_id",
            "customer_id",
            "customer_name",
            "city",
            "state",
            "segment",
            "product_id",
            "product_name",
            "category",
            "sub_category",
            "order_date",
            "order_year",
            "order_month",
            "quantity",
            "unit_price",
            "discount_rate",
            "gross_amount",
            "discount_amount",
            "net_amount",
            "profit_amount",
            "status",
            "payment_method",
            "_silver_updated_at",
        )
    )
    return enriched_df, quarantine_df


def transform_bronze_to_silver() -> None:
    """Run Bronze-to-Silver Delta transformations for customers, products, and orders."""
    logger.info("Starting Bronze-to-Silver transformation.")
    spark = create_spark_session("BronzeToSilver")
    try:
        customers_df = clean_customers(spark).cache()
        products_df = clean_products(spark).cache()
        orders_df, quarantine_df = clean_and_enrich_orders(
            spark, customers_df, products_df
        )

        upsert_delta_table(spark, customers_df, SILVER_DIR / "customers", "customer_id")
        upsert_delta_table(spark, products_df, SILVER_DIR / "products", "product_id")
        upsert_delta_table(
            spark,
            orders_df,
            SILVER_DIR / "orders",
            "order_id",
            partition_by=["order_month"],
        )

        quarantine_count = quarantine_df.count()
        if quarantine_count > 0:
            quarantine_df.write.format("delta").mode("overwrite").save(
                str(SILVER_DIR / "quarantine_orders")
            )
            logger.warning(
                "Quarantined %d invalid order records to silver/quarantine_orders.",
                quarantine_count,
            )

        logger.info(
            "Silver counts — customers: %d, products: %d, orders: %d.",
            customers_df.count(),
            products_df.count(),
            orders_df.count(),
        )
        customers_df.unpersist()
        products_df.unpersist()
        logger.info("Bronze-to-Silver transformation completed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    transform_bronze_to_silver()

