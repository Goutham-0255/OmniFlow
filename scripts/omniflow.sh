#!/usr/bin/env bash
set -e

ACTION="${1:-status}"

case "$ACTION" in
  seed)
    echo "Starting MySQL and seeding data..."
    docker compose --profile infra up -d mysql
    docker compose --profile infra run --rm mysql-seeder
    ;;
  streaming)
    echo "Starting Streaming stack (MySQL + Kafka KRaft + ClickHouse + Stream Producer)..."
    docker compose --profile streaming up -d
    ;;
  batch)
    echo "Running Batch ETL (MySQL -> PySpark Bronze/Silver/Gold -> Postgres -> dbt)..."
    docker compose --profile batch up -d mysql postgres
    docker compose --profile batch run --rm mysql-seeder
    docker compose --profile batch run --rm spark-etl
    docker compose --profile transform run --rm dbt
    ;;
  transform)
    echo "Running dbt snapshot, run, and test..."
    docker compose --profile transform up -d postgres
    docker compose --profile transform run --rm dbt
    ;;
  orchestrate)
    echo "Starting Airflow LocalExecutor (UI at http://localhost:8080)..."
    docker compose --profile orchestrate up -d
    ;;
  bi)
    echo "Starting BI stack (Postgres + ClickHouse + Metabase at http://localhost:3000)..."
    docker compose --profile bi up -d
    ;;
  down)
    echo "Stopping all OmniFlow containers (preserving volumes)..."
    docker compose --profile infra --profile streaming --profile batch --profile transform --profile orchestrate --profile bi down
    ;;
  status)
    docker compose ps
    ;;
  *)
    echo "Usage: ./scripts/omniflow.sh {seed|streaming|batch|transform|orchestrate|bi|down|status}"
    exit 1
    ;;
esac
