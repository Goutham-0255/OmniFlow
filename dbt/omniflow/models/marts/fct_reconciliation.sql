SELECT
    ingest_date,
    anomaly_type,
    COUNT(*) AS anomaly_count,
    COALESCE(SUM(amount), 0)::NUMERIC(12, 2) AS total_flagged_amount
FROM {{ ref('stg_quarantine_anomalies') }}
GROUP BY ingest_date, anomaly_type
