"""
OmniFlow Silver Lakehouse -> PostgreSQL Warehouse Loader

Loads cleaned Silver Parquet tables from /app/data_lake/silver/ into
PostgreSQL `raw.*` tables for dbt Core transformations and testing.
"""

import os
from pathlib import Path

from pyspark.sql import SparkSession

JARS = "/opt/spark-jars/postgresql-42.7.4.jar"
DATA_LAKE = Path(os.getenv("DATA_LAKE_DIR", "/app/data_lake"))


def build_spark() -> SparkSession:
    driver_mem = os.getenv("SPARK_DRIVER_MEMORY", "768m")
    return (
        SparkSession.builder.appName("OmniFlow-Load-Postgres")
        .master("local[2]")
        .config("spark.driver.memory", driver_mem)
        .config("spark.jars", JARS)
        .getOrCreate()
    )


def pg_jdbc_url() -> str:
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "omniflow_dw")
    return f"jdbc:postgresql://{host}:{port}/{db}"


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    url = pg_jdbc_url()
    user = os.getenv("POSTGRES_USER", "omniflow")
    password = os.getenv("POSTGRES_PASSWORD", "omniflow_pass")

    tables = [
        "customers",
        "products",
        "orders",
        "order_items",
        "payments",
        "quarantine_anomalies",
    ]

    for tbl in tables:
        parquet_path = str(DATA_LAKE / "silver" / tbl)
        df = spark.read.parquet(parquet_path)
        (
            df.write.format("jdbc")
            .option("url", url)
            .option("dbtable", f"raw.{tbl}")
            .option("user", user)
            .option("password", password)
            .option("driver", "org.postgresql.Driver")
            .option("truncate", "true")
            .mode("overwrite")
            .save()
        )
        print(f"[load_to_postgres] Loaded raw.{tbl} ({df.count()} rows)")

    spark.stop()
    print("[load_to_postgres] All Silver tables loaded into PostgreSQL.")


if __name__ == "__main__":
    main()
