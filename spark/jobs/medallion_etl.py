"""
OmniFlow Medallion Lakehouse ETL (PySpark Local Mode)

Reads operational tables from MySQL -> writes:
  1. Bronze: raw Parquet snapshots (/app/data_lake/bronze/...)
  2. Silver: deduplicated, FK-validated, anomaly-filtered Parquet (/app/data_lake/silver/...)
             + quarantine_anomalies Parquet for reconciliation
  3. Gold:   business-ready Parquet aggregates (/app/data_lake/gold/...)
"""

import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

JARS = "/opt/spark-jars/mysql-connector-j-8.4.0.jar,/opt/spark-jars/postgresql-42.7.4.jar"
DATA_LAKE = Path(os.getenv("DATA_LAKE_DIR", "/app/data_lake"))


def build_spark() -> SparkSession:
    driver_mem = os.getenv("SPARK_DRIVER_MEMORY", "768m")
    return (
        SparkSession.builder.appName("OmniFlow-Medallion-ETL")
        .master("local[2]")
        .config("spark.driver.memory", driver_mem)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.jars", JARS)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def mysql_jdbc_url() -> str:
    host = os.getenv("MYSQL_HOST", "mysql")
    port = os.getenv("MYSQL_PORT", "3306")
    db = os.getenv("MYSQL_DATABASE", "omniflow_oltp")
    return f"jdbc:mysql://{host}:{port}/{db}?useSSL=false&allowPublicKeyRetrieval=true"


def read_mysql_table(spark: SparkSession, table: str):
    return (
        spark.read.format("jdbc")
        .option("url", mysql_jdbc_url())
        .option("dbtable", table)
        .option("user", os.getenv("MYSQL_USER", "omniflow"))
        .option("password", os.getenv("MYSQL_PASSWORD", "omniflow_pass"))
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .load()
    )


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    tables = ["customers", "products", "orders", "order_items", "payments"]
    bronze_dfs = {}

    # ------------------------------------------------------------------
    # 1. BRONZE LAYER (Raw MySQL -> Partitioned Parquet)
    # ------------------------------------------------------------------
    print("[spark-etl] Writing Bronze layer...")
    for tbl in tables:
        df = read_mysql_table(spark, tbl).withColumn("ingest_date", F.lit(ingest_date))
        bronze_path = str(DATA_LAKE / "bronze" / tbl)
        df.write.mode("overwrite").partitionBy("ingest_date").parquet(bronze_path)
        bronze_dfs[tbl] = spark.read.parquet(bronze_path)
        print(f"  Bronze {tbl}: {bronze_dfs[tbl].count()} rows")

    # ------------------------------------------------------------------
    # 2. SILVER LAYER (Deduplicated, FK-Validated, Anomaly Quarantine)
    # ------------------------------------------------------------------
    print("[spark-etl] Writing Silver layer...")
    silver_customers = bronze_dfs["customers"].dropDuplicates(["customer_id"])
    silver_products = bronze_dfs["products"].dropDuplicates(["product_id"])

    valid_cust_ids = silver_customers.select("customer_id")
    valid_prod_ids = silver_products.select("product_id")

    # Orders: split valid vs orphan customer_id
    orders_dedup = bronze_dfs["orders"].dropDuplicates(["order_id"])
    orders_with_fk = orders_dedup.join(
        valid_cust_ids.withColumn("_valid_cust", F.lit(1)), on="customer_id", how="left"
    )
    silver_orders = (
        orders_with_fk.filter(F.col("_valid_cust") == 1)
        .drop("_valid_cust")
        .withColumn("order_month", F.date_format("order_purchase_ts", "yyyy-MM"))
    )
    orphan_orders = orders_with_fk.filter(F.col("_valid_cust").isNull()).select(
        F.lit("orphan_order_customer").alias("anomaly_type"),
        F.col("order_id").alias("record_id"),
        F.col("customer_id").alias("detail"),
        F.lit(0.0).cast("double").alias("amount"),
        F.lit(ingest_date).alias("ingest_date"),
    )

    # Order Items: split valid vs orphan product_id
    items_dedup = bronze_dfs["order_items"].dropDuplicates(["order_item_id"])
    items_with_fk = items_dedup.join(
        valid_prod_ids.withColumn("_valid_prod", F.lit(1)), on="product_id", how="left"
    )
    silver_order_items = items_with_fk.filter(F.col("_valid_prod") == 1).drop("_valid_prod")
    orphan_items = items_with_fk.filter(F.col("_valid_prod").isNull()).select(
        F.lit("orphan_item_product").alias("anomaly_type"),
        F.col("order_id").alias("record_id"),
        F.col("product_id").alias("detail"),
        F.col("item_price").cast("double").alias("amount"),
        F.lit(ingest_date).alias("ingest_date"),
    )

    # Payments: split valid (> 0) vs zero/negative anomalies
    payments_dedup = bronze_dfs["payments"].dropDuplicates(["payment_id"])
    silver_payments = payments_dedup.filter(F.col("payment_value") > 0)
    bad_payments = payments_dedup.filter(F.col("payment_value") <= 0).select(
        F.lit("non_positive_payment").alias("anomaly_type"),
        F.col("payment_id").alias("record_id"),
        F.col("order_id").alias("detail"),
        F.col("payment_value").cast("double").alias("amount"),
        F.lit(ingest_date).alias("ingest_date"),
    )

    quarantine = orphan_orders.unionByName(orphan_items).unionByName(bad_payments)

    silver_customers.write.mode("overwrite").parquet(str(DATA_LAKE / "silver" / "customers"))
    silver_products.write.mode("overwrite").parquet(str(DATA_LAKE / "silver" / "products"))
    silver_orders.write.mode("overwrite").partitionBy("order_month").parquet(
        str(DATA_LAKE / "silver" / "orders")
    )
    silver_order_items.write.mode("overwrite").parquet(str(DATA_LAKE / "silver" / "order_items"))
    silver_payments.write.mode("overwrite").parquet(str(DATA_LAKE / "silver" / "payments"))
    quarantine.write.mode("overwrite").parquet(str(DATA_LAKE / "silver" / "quarantine_anomalies"))

    print(f"  Silver quarantine_anomalies: {quarantine.count()} rows")

    # ------------------------------------------------------------------
    # 3. GOLD LAYER (Aggregated Parquet Marts)
    # ------------------------------------------------------------------
    print("[spark-etl] Writing Gold layer...")
    daily_revenue = (
        silver_orders.join(silver_payments, on="order_id", how="inner")
        .withColumn("order_date", F.to_date("order_purchase_ts"))
        .groupBy("order_date")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.round(F.sum("payment_value"), 2).alias("gross_revenue"),
            F.round(
                F.sum(
                    F.when(F.col("payment_status") == "approved", F.col("payment_value")).otherwise(0)
                ),
                2,
            ).alias("approved_revenue"),
        )
    )
    daily_revenue.write.mode("overwrite").parquet(str(DATA_LAKE / "gold" / "daily_revenue"))

    category_perf = (
        silver_order_items.join(silver_products, on="product_id", how="inner")
        .groupBy("category_name")
        .agg(
            F.sum("quantity").alias("total_units"),
            F.round(F.sum(F.col("quantity") * F.col("item_price")), 2).alias("total_revenue"),
        )
    )
    category_perf.write.mode("overwrite").parquet(str(DATA_LAKE / "gold" / "category_performance"))

    reconciliation_summary = quarantine.groupBy("anomaly_type").agg(
        F.count("*").alias("record_count"),
        F.round(F.sum("amount"), 2).alias("total_amount"),
    )
    reconciliation_summary.write.mode("overwrite").parquet(
        str(DATA_LAKE / "gold" / "reconciliation_summary"
    ))

    spark.stop()
    print("[spark-etl] Medallion ETL complete.")


if __name__ == "__main__":
    main()
