-- ============================================================
-- Analytics Warehouse Initialization
-- Creates the Gold layer tables in PostgreSQL
-- ============================================================

-- Create analytics schema
CREATE SCHEMA IF NOT EXISTS analytics;

-- ─── Dimension Tables ───

CREATE TABLE IF NOT EXISTS analytics.dim_users (
    user_key        SERIAL PRIMARY KEY,
    user_id         VARCHAR(50) UNIQUE NOT NULL,
    user_name       VARCHAR(100),
    user_email      VARCHAR(200),
    user_tier       VARCHAR(20),     -- free, premium, enterprise
    signup_date     DATE,
    country         VARCHAR(50),
    loaded_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS analytics.dim_products (
    product_key     SERIAL PRIMARY KEY,
    product_id      VARCHAR(50) UNIQUE NOT NULL,
    product_name    VARCHAR(200),
    category        VARCHAR(100),
    subcategory     VARCHAR(100),
    price           DECIMAL(10,2),
    loaded_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS analytics.dim_date (
    date_key        INTEGER PRIMARY KEY,   -- YYYYMMDD
    full_date       DATE UNIQUE NOT NULL,
    year            INTEGER,
    quarter         INTEGER,
    month           INTEGER,
    month_name      VARCHAR(20),
    week_of_year    INTEGER,
    day_of_week     INTEGER,
    day_name        VARCHAR(20),
    is_weekend      BOOLEAN
);

-- ─── Fact Tables ───

CREATE TABLE IF NOT EXISTS analytics.fact_events (
    event_id        VARCHAR(50) PRIMARY KEY,
    event_type      VARCHAR(50) NOT NULL,
    user_id         VARCHAR(50),
    product_id      VARCHAR(50),
    session_id      VARCHAR(50),
    event_timestamp TIMESTAMP NOT NULL,
    date_key        INTEGER REFERENCES analytics.dim_date(date_key),
    revenue         DECIMAL(10,2) DEFAULT 0,
    quantity        INTEGER DEFAULT 0,
    device_type     VARCHAR(30),
    browser         VARCHAR(50),
    loaded_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS analytics.fact_daily_metrics (
    metric_date     DATE NOT NULL,
    date_key        INTEGER REFERENCES analytics.dim_date(date_key),
    total_events    INTEGER,
    unique_users    INTEGER,
    total_revenue   DECIMAL(12,2),
    page_views      INTEGER,
    add_to_carts    INTEGER,
    purchases       INTEGER,
    conversion_rate DECIMAL(5,4),
    avg_session_events DECIMAL(8,2),
    loaded_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (metric_date)
);

-- ─── Populate dim_date (2024-2035) ───

INSERT INTO analytics.dim_date (date_key, full_date, year, quarter, month, month_name, week_of_year, day_of_week, day_name, is_weekend)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER AS date_key,
    d AS full_date,
    EXTRACT(YEAR FROM d)::INTEGER AS year,
    EXTRACT(QUARTER FROM d)::INTEGER AS quarter,
    EXTRACT(MONTH FROM d)::INTEGER AS month,
    TO_CHAR(d, 'Month') AS month_name,
    EXTRACT(WEEK FROM d)::INTEGER AS week_of_year,
    EXTRACT(DOW FROM d)::INTEGER AS day_of_week,
    TO_CHAR(d, 'Day') AS day_name,
    EXTRACT(DOW FROM d) IN (0, 6) AS is_weekend
FROM generate_series('2024-01-01'::DATE, '2035-12-31'::DATE, '1 day'::INTERVAL) AS d
ON CONFLICT (date_key) DO NOTHING;

-- ─── Indexes ───

CREATE INDEX IF NOT EXISTS idx_fact_events_date ON analytics.fact_events(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_events_user ON analytics.fact_events(user_id);
CREATE INDEX IF NOT EXISTS idx_fact_events_type ON analytics.fact_events(event_type);
CREATE INDEX IF NOT EXISTS idx_fact_events_product ON analytics.fact_events(product_id);
