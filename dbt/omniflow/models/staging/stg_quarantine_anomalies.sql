SELECT
    anomaly_type,
    record_id,
    detail,
    amount::NUMERIC(12, 2) AS amount,
    ingest_date
FROM {{ source('raw', 'quarantine_anomalies') }}
