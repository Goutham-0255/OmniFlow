# Metabase BI Setup Guide

Start the BI profile:
```powershell
.\scripts\omniflow.ps1 bi
```
Open **http://localhost:3000** and complete the initial admin setup.

## 1. Connect Data Sources

### A. PostgreSQL (Data Warehouse — Star Schema & Reconciliation)
- **Database type:** PostgreSQL
- **Host:** `postgres`
- **Port:** `5432`
- **Database name:** `omniflow_dw`
- **Username:** `omniflow`
- **Password:** `omniflow_pass`

### B. ClickHouse (OLAP — Real-Time Clickstream & Funnels)
Metabase supports ClickHouse via the community/built-in ClickHouse driver or HTTP/JDBC. If your Metabase build does not bundle the ClickHouse driver by default, you can query ClickHouse directly via `http://localhost:8123` or add the ClickHouse Metabase plugin JAR to `./metabase/plugins`.

---

## 2. Recommended Dashboard Panels

1. **Funnel Conversion (ClickHouse)** — use queries in `clickhouse/queries/funnel_analytics.sql`.
2. **Monthly Revenue & Subscription Tiers (Postgres):**
   ```sql
   SELECT order_month, plan_tier, active_customers, total_orders, transactional_revenue, avg_order_value
   FROM analytics_analytics.mart_revenue_cohorts
   ORDER BY order_month, plan_tier;
   ```
3. **Top Product Categories (Postgres):**
   ```sql
   SELECT p.category_name, SUM(oi.quantity) AS units_sold, SUM(oi.line_total) AS revenue
   FROM analytics_staging.stg_order_items oi
   JOIN analytics_analytics.dim_products p ON oi.product_id = p.product_id
   GROUP BY p.category_name
   ORDER BY revenue DESC
   LIMIT 10;
   ```
4. **Payment Method Split (Postgres):**
   ```sql
   SELECT payment_type, COUNT(*) AS tx_count, SUM(payment_value) AS total_value
   FROM analytics_analytics.fct_payments
   GROUP BY payment_type
   ORDER BY total_value DESC;
   ```
5. **Data Quality & Reconciliation (Postgres):**
   ```sql
   SELECT ingest_date, anomaly_type, anomaly_count, total_flagged_amount
   FROM analytics_analytics.fct_reconciliation
   ORDER BY ingest_date DESC, anomaly_count DESC;
   ```
6. **SCD Type 2 Customer Tier Upgrades (Postgres):**
   ```sql
   SELECT customer_id, plan_tier, city, valid_from, valid_to, is_current
   FROM analytics_analytics.dim_customers
   WHERE customer_id IN (
       SELECT customer_id FROM analytics_analytics.dim_customers GROUP BY customer_id HAVING COUNT(*) > 1
   )
   ORDER BY customer_id, valid_from;
   ```
