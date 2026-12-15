-- Initialize databases and schemas in PostgreSQL
CREATE DATABASE airflow;

\connect omniflow_dw;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS snapshots;
