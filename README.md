# OmniFlow — End-to-End E-Commerce & Subscription Data Platform

A 100% open-source, locally runnable Data Engineering platform built with Docker, designed to run smoothly on **8–16 GB RAM** machines using staged Docker Compose profiles.

## Architecture

- **Operational Source (OLTP):** MySQL 8.0 (`customers`, `products`, `orders`, `order_items`, `payments`)
- **Batch & Stream Generators:** Python 3.11 (`generator/seed_mysql.py` with Olist CSV auto-detection or synthetic fallback + anomaly injection; `generator/stream_producer.py` emitting `user_clickstream` events)
- **Streaming Broker:** Apache Kafka in KRaft mode (no ZooKeeper)
- **Real-Time OLAP:** ClickHouse with Kafka Engine + Materialized Views (`clickstream_raw` + deduplicated `clickstream_events`)
- **Lakehouse Processing:** PySpark (local mode) writing partitioned Parquet to `./data_lake/{bronze,silver,gold}` with anomaly quarantine
- **Data Warehouse & Modeling:** PostgreSQL 15 + dbt Core (`dbt-postgres`) Star Schema, SCD Type 2 (`snap_customers`), and automated tests
- **Orchestration:** Apache Airflow (`LocalExecutor`)
- **BI & Visualization:** Metabase Open Source

---

## Quickstart (8 GB RAM Staged Workflow)

Use the helper script `scripts\omniflow.ps1` so only 2–4 containers run at a time:

### 1. Run Streaming Pipeline (Kafka + ClickHouse + Producer)
```powershell
.\scripts\omniflow.ps1 seed
.\scripts\omniflow.ps1 streaming
```
Verify funnel & duplicate detection in ClickHouse:
```powershell
docker exec -it omniflow-clickhouse clickhouse-client --user omniflow --password omniflow_pass --multiquery < clickhouse\queries\funnel_analytics.sql
```
Stop streaming when done to free RAM:
```powershell
.\scripts\omniflow.ps1 down
```

### 2. Run Batch Lakehouse + Warehouse Pipeline (MySQL -> PySpark -> Postgres -> dbt)
```powershell
.\scripts\omniflow.ps1 batch
```
This will:
1. Seed MySQL (or apply incremental SCD2 customer updates if already seeded)
2. Run `spark/jobs/medallion_etl.py` -> `./data_lake/{bronze,silver,gold}` Parquet
3. Run `spark/jobs/load_to_postgres.py` -> PostgreSQL `raw.*`
4. Run `dbt snapshot && dbt run && dbt test`

### 3. Run Orchestration (Airflow)
```powershell
.\scripts\omniflow.ps1 orchestrate
```
Open **http://localhost:8080** (`admin` / `admin`) and trigger `omniflow_batch_pipeline`.

### 4. Run BI Dashboards (Metabase)
```powershell
.\scripts\omniflow.ps1 bi
```
Open **http://localhost:3000** and follow [metabase/README.md](metabase/README.md).

---

## Using the Olist Dataset (Optional)
Place the 5 Olist CSV files in `./raw_data/` before running `seed`:
- `olist_customers_dataset.csv`
- `olist_products_dataset.csv`
- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`

If omitted, `seed_mysql.py` automatically generates ~10,000 customers, ~2,000 products, and ~50,000 orders with intentional anomalies.
