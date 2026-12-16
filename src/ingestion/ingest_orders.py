"""Ingest raw e-commerce CSV datasets into the Bronze Delta Lake layer."""

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from src.utilities.spark_session import (
    BRONZE_DIR,
    RAW_DATA_DIR,
    create_spark_session,
    get_logger,
)

logger = get_logger("ingestion.bronze")

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", IntegerType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("order_date", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("discount_rate", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("payment_method", StringType(), True),
    ]
)

CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", IntegerType(), True),
        StructField("customer_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("segment", StringType(), True),
        StructField("signup_date", StringType(), True),
    ]
)

PRODUCTS_SCHEMA = StructType(
    [
        StructField("product_id", IntegerType(), True),
        StructField("product_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("sub_category", StringType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("cost_price", DoubleType(), True),
    ]
)


def ingest_csv_to_bronze(
    spark: SparkSession,
    dataset_name: str,
    schema: StructType,
    partition_by_ingestion_date: bool = False,
) -> int:
    """Ingest raw CSV files for a dataset into a Bronze Delta table idempotently."""
    source_path = RAW_DATA_DIR / dataset_name
    target_path = BRONZE_DIR / dataset_name

    csv_files = list(source_path.glob("*.csv"))
    if not csv_files:
        logger.warning("No CSV files found in %s; skipping.", source_path)
        return 0

    df = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(str(source_path))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_ingestion_date", F.current_date())
    )

    if DeltaTable.isDeltaTable(spark, str(target_path)):
        existing_files = (
            spark.read.format("delta")
            .load(str(target_path))
            .select("_source_file")
            .distinct()
        )
        df = df.join(existing_files, on="_source_file", how="left_anti")

    new_count = df.count()
    if new_count == 0:
        logger.info("Bronze '%s': no new files to ingest.", dataset_name)
        return 0

    writer = df.write.format("delta").mode("append").option("mergeSchema", "true")
    if partition_by_ingestion_date:
        writer = writer.partitionBy("_ingestion_date")
    writer.save(str(target_path))

    logger.info("Bronze '%s': ingested %d rows into %s.", dataset_name, new_count, target_path)
    return new_count


def ingest_orders(spark: SparkSession) -> int:
    """Ingest raw orders CSV files into the Bronze orders Delta table."""
    return ingest_csv_to_bronze(
        spark, "orders", ORDERS_SCHEMA, partition_by_ingestion_date=True
    )


def ingest_customers(spark: SparkSession) -> int:
    """Ingest raw customers CSV files into the Bronze customers Delta table."""
    return ingest_csv_to_bronze(spark, "customers", CUSTOMERS_SCHEMA)


def ingest_products(spark: SparkSession) -> int:
    """Ingest raw products CSV files into the Bronze products Delta table."""
    return ingest_csv_to_bronze(spark, "products", PRODUCTS_SCHEMA)


def run_ingestion() -> None:
    """Execute Bronze ingestion for all raw e-commerce datasets."""
    logger.info("Starting Bronze ingestion pipeline.")
    spark = create_spark_session("BronzeIngestion")
    try:
        ingest_customers(spark)
        ingest_products(spark)
        ingest_orders(spark)
        logger.info("Bronze ingestion pipeline completed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    run_ingestion()

