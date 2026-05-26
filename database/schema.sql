-- DataForge ETL — PostgreSQL Schema
-- Run once on first boot (handled by Docker init)

CREATE SCHEMA IF NOT EXISTS dataforge;

-- ─────────────────────────────────────────
-- Sales orders (from CSV source)
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dataforge.sales_orders (
    id              SERIAL PRIMARY KEY,
    order_id        VARCHAR(20) UNIQUE NOT NULL,
    customer_id     VARCHAR(20),
    product_name    VARCHAR(100) NOT NULL,
    category        VARCHAR(50),
    quantity        INTEGER NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(10, 2) NOT NULL CHECK (unit_price >= 0),
    total_price     NUMERIC(10, 2) GENERATED ALWAYS AS (quantity * unit_price) STORED,
    order_date      DATE NOT NULL,
    region          VARCHAR(20),
    status          VARCHAR(20) DEFAULT 'completed',
    ingested_at     TIMESTAMPTZ DEFAULT NOW(),
    batch_id        VARCHAR(50)
);

-- ─────────────────────────────────────────
-- User events (from JSON source)
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dataforge.user_events (
    id                  SERIAL PRIMARY KEY,
    event_id            VARCHAR(20) UNIQUE NOT NULL,
    user_id             VARCHAR(20),
    event_type          VARCHAR(30) NOT NULL,
    page                VARCHAR(200),
    session_id          VARCHAR(20),
    device              VARCHAR(20),
    country             VARCHAR(5),
    duration_seconds    INTEGER DEFAULT 0,
    recorded_at         TIMESTAMPTZ NOT NULL,
    ingested_at         TIMESTAMPTZ DEFAULT NOW(),
    batch_id            VARCHAR(50)
);

-- ─────────────────────────────────────────
-- Weather records (from mock API source)
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dataforge.weather_records (
    id                  SERIAL PRIMARY KEY,
    record_id           VARCHAR(20) UNIQUE NOT NULL,
    city                VARCHAR(100) NOT NULL,
    country_code        VARCHAR(5),
    temperature_c       NUMERIC(5, 1),
    humidity_pct        INTEGER CHECK (humidity_pct BETWEEN 0 AND 100),
    wind_speed_kmh      NUMERIC(6, 1),
    condition           VARCHAR(30),
    recorded_at         TIMESTAMPTZ NOT NULL,
    ingested_at         TIMESTAMPTZ DEFAULT NOW(),
    batch_id            VARCHAR(50)
);

-- ─────────────────────────────────────────
-- Pipeline execution metrics
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dataforge.pipeline_runs (
    id              SERIAL PRIMARY KEY,
    batch_id        VARCHAR(50) UNIQUE NOT NULL,
    dag_id          VARCHAR(100),
    source_type     VARCHAR(20),          -- csv | json | api
    run_date        DATE NOT NULL,
    records_read    INTEGER DEFAULT 0,
    records_valid   INTEGER DEFAULT 0,
    records_failed  INTEGER DEFAULT 0,
    records_loaded  INTEGER DEFAULT 0,
    s3_archive_key  VARCHAR(500),
    status          VARCHAR(20) DEFAULT 'running',  -- running | success | failed
    error_message   TEXT,
    started_at      TIMESTAMPTZ DEFAULT NOW(),
    finished_at     TIMESTAMPTZ
);

-- ─────────────────────────────────────────
-- Data quality violations log
-- ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dataforge.quality_violations (
    id              SERIAL PRIMARY KEY,
    batch_id        VARCHAR(50),
    source_type     VARCHAR(20),
    record_ref      VARCHAR(50),           -- order_id / event_id / record_id
    field_name      VARCHAR(50),
    violation_type  VARCHAR(50),           -- null_value | out_of_range | invalid_format
    raw_value       TEXT,
    logged_at       TIMESTAMPTZ DEFAULT NOW()
);

-- ─────────────────────────────────────────
-- Indexes
-- ─────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_sales_order_date   ON dataforge.sales_orders (order_date);
CREATE INDEX IF NOT EXISTS idx_sales_batch        ON dataforge.sales_orders (batch_id);
CREATE INDEX IF NOT EXISTS idx_events_recorded_at ON dataforge.user_events (recorded_at);
CREATE INDEX IF NOT EXISTS idx_events_batch       ON dataforge.user_events (batch_id);
CREATE INDEX IF NOT EXISTS idx_weather_city       ON dataforge.weather_records (city);
CREATE INDEX IF NOT EXISTS idx_runs_source        ON dataforge.pipeline_runs (source_type, run_date);
