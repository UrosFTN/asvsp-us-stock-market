-- Curated zone: star schema in Citus (single node).
-- Runs once, on the first start of the Citus container (empty volume).
-- Only dimensions and the alert fact table are created here. The fact tables
-- for the ten batch questions and the stream reference tables are added in KT3.

CREATE EXTENSION IF NOT EXISTS citus;

CREATE SCHEMA IF NOT EXISTS curated;

-- Master data for tickers (G4.4): shared by the batch path and the stream path.
CREATE TABLE IF NOT EXISTS curated.dim_ticker (
    ticker            TEXT PRIMARY KEY,
    company_name      TEXT,
    sector            TEXT,
    sector_etf        TEXT,            -- e.g. XLK for technology stocks
    is_etf            BOOLEAN NOT NULL DEFAULT FALSE,
    is_watchlist      BOOLEAN NOT NULL DEFAULT FALSE,  -- one of the 30 streamed symbols
    previous_tickers  TEXT[]           -- renames, e.g. META was FB
);

-- Calendar dimension for daily facts.
CREATE TABLE IF NOT EXISTS curated.dim_date (
    date_key     INTEGER PRIMARY KEY,  -- yyyymmdd
    full_date    DATE NOT NULL UNIQUE,
    year         SMALLINT NOT NULL,
    quarter      SMALLINT NOT NULL,
    month        SMALLINT NOT NULL,
    day_of_week  SMALLINT NOT NULL,
    decade       SMALLINT NOT NULL
);

-- Yearly US inflation (World Bank indicator FP.CPI.TOTL.ZG).
CREATE TABLE IF NOT EXISTS curated.dim_inflation (
    year                SMALLINT PRIMARY KEY,
    cpi_inflation_pct   NUMERIC(8, 4)
);

-- Alerts written by the five stream processors (Sarah's dashboard).
CREATE TABLE IF NOT EXISTS curated.fact_alert (
    alert_id        BIGSERIAL PRIMARY KEY,
    processor       SMALLINT NOT NULL,      -- 1..5, matches the KT1 question number
    alert_type      TEXT NOT NULL,          -- e.g. price_move, volume_spike
    ticker          TEXT NOT NULL REFERENCES curated.dim_ticker (ticker),
    window_start    TIMESTAMPTZ NOT NULL,   -- event time, UTC
    window_end      TIMESTAMPTZ NOT NULL,
    measured_value  DOUBLE PRECISION,
    threshold       DOUBLE PRECISION,
    details         JSONB,
    is_replay       BOOLEAN NOT NULL DEFAULT FALSE,
    detected_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS fact_alert_detected_at_idx ON curated.fact_alert (detected_at DESC);
CREATE INDEX IF NOT EXISTS fact_alert_ticker_idx      ON curated.fact_alert (ticker, window_start);
