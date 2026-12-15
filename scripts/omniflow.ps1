param(
    [Parameter(Position=0)]
    [ValidateSet("streaming", "batch", "transform", "orchestrate", "bi", "down", "status", "seed")]
    [string]$Action = "status"
)

switch ($Action) {
    "seed" {
        Write-Host "Starting MySQL and seeding data..." -ForegroundColor Cyan
        docker compose --profile infra up -d mysql
        docker compose --profile infra run --rm mysql-seeder
    }
    "streaming" {
        Write-Host "Starting Streaming stack (MySQL + Kafka KRaft + ClickHouse + Stream Producer)..." -ForegroundColor Cyan
        docker compose --profile streaming up -d
    }
    "batch" {
        Write-Host "Running Batch ETL (MySQL -> PySpark Bronze/Silver/Gold -> Postgres -> dbt)..." -ForegroundColor Cyan
        docker compose --profile batch up -d mysql postgres
        docker compose --profile batch run --rm mysql-seeder
        docker compose --profile batch run --rm spark-etl
        docker compose --profile transform run --rm dbt
    }
    "transform" {
        Write-Host "Running dbt snapshot, run, and test..." -ForegroundColor Cyan
        docker compose --profile transform up -d postgres
        docker compose --profile transform run --rm dbt
    }
    "orchestrate" {
        Write-Host "Starting Airflow LocalExecutor (UI at http://localhost:8080)..." -ForegroundColor Cyan
        docker compose --profile orchestrate up -d
    }
    "bi" {
        Write-Host "Starting BI stack (Postgres + ClickHouse + Metabase at http://localhost:3000)..." -ForegroundColor Cyan
        docker compose --profile bi up -d
    }
    "down" {
        Write-Host "Stopping all OmniFlow containers (preserving volumes)..." -ForegroundColor Yellow
        docker compose --profile infra --profile streaming --profile batch --profile transform --profile orchestrate --profile bi down
    }
    "status" {
        docker compose ps
    }
}
