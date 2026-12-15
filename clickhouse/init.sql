CREATE DATABASE IF NOT EXISTS omniflow_olap;

-- 1. Kafka Engine source table consuming from user_clickstream
CREATE TABLE IF NOT EXISTS omniflow_olap.clickstream_kafka
(
    event_id String,
    session_id String,
    customer_id String,
    product_id String,
    event_type String,
    event_ts String,
    device String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'user_clickstream',
    kafka_group_name = 'clickhouse_omniflow_consumer',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_skip_broken_messages = 10;

-- 2. Raw append-only table (retains duplicates for reconciliation & retry monitoring)
CREATE TABLE IF NOT EXISTS omniflow_olap.clickstream_raw
(
    event_id String,
    session_id String,
    customer_id String,
    product_id String,
    event_type LowCardinality(String),
    event_ts DateTime,
    device LowCardinality(String),
    ingested_at DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_ts)
ORDER BY (event_ts, event_id);

-- 3. Deduplicated table (ReplacingMergeTree keyed by event_id)
CREATE TABLE IF NOT EXISTS omniflow_olap.clickstream_events
(
    event_id String,
    session_id String,
    customer_id String,
    product_id String,
    event_type LowCardinality(String),
    event_ts DateTime,
    device LowCardinality(String),
    ingested_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(event_ts)
ORDER BY (event_id);

-- 4. Materialized Views: Kafka -> Raw & Deduplicated
CREATE MATERIALIZED VIEW IF NOT EXISTS omniflow_olap.mv_clickstream_to_raw
TO omniflow_olap.clickstream_raw
AS
SELECT
    event_id,
    session_id,
    customer_id,
    product_id,
    event_type,
    parseDateTimeBestEffortOrZero(event_ts) AS event_ts,
    device
FROM omniflow_olap.clickstream_kafka;

CREATE MATERIALIZED VIEW IF NOT EXISTS omniflow_olap.mv_clickstream_to_dedup
TO omniflow_olap.clickstream_events
AS
SELECT
    event_id,
    session_id,
    customer_id,
    product_id,
    event_type,
    parseDateTimeBestEffortOrZero(event_ts) AS event_ts,
    device
FROM omniflow_olap.clickstream_kafka;
