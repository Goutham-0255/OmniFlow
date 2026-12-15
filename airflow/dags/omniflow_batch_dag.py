"""
OmniFlow Batch Orchestration DAG (Apache Airflow — LocalExecutor)

Runs daily (or manually triggered) to:
1. Execute PySpark Medallion ETL (MySQL -> Bronze/Silver/Gold Parquet)
2. Load Silver Parquet tables into PostgreSQL `raw.*`
3. Run `dbt snapshot` (SCD Type 2 on customers)
4. Run `dbt run` (Staging + Star Schema Marts)
5. Run `dbt test` (Data quality & referential integrity checks)
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "omniflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="omniflow_batch_pipeline",
    default_args=default_args,
    description="End-to-end MySQL -> PySpark Medallion -> Postgres -> dbt pipeline",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["omniflow", "etl", "dbt"],
) as dag:

    spark_medallion_etl = BashOperator(
        task_id="spark_medallion_etl",
        bash_command="python /opt/airflow/spark/jobs/medallion_etl.py",
    )

    load_silver_to_postgres = BashOperator(
        task_id="load_silver_to_postgres",
        bash_command="python /opt/airflow/spark/jobs/load_to_postgres.py",
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command="cd /opt/airflow/dbt/omniflow && dbt snapshot",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt/omniflow && dbt run",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/dbt/omniflow && dbt test",
    )

    spark_medallion_etl >> load_silver_to_postgres >> dbt_snapshot >> dbt_run >> dbt_test
