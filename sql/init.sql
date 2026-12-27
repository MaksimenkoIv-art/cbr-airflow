CREATE TABLE IF NOT EXISTS raw_cbr (
    request_date  DATE NOT NULL,
    response_date DATE,
    xml           TEXT NOT NULL,
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_raw_cbr_request_date UNIQUE (request_date)
);

CREATE TABLE IF NOT EXISTS rates (
    rate_date      DATE NOT NULL,
    char_code      VARCHAR(10) NOT NULL,
    name           TEXT NOT NULL,
    nominal        INTEGER NOT NULL CHECK (nominal > 0),
    value          NUMERIC(18, 6) NOT NULL CHECK (value > 0),
    value_per_unit NUMERIC(18, 6) NOT NULL CHECK (value_per_unit > 0),
    PRIMARY KEY (rate_date, char_code)
);

CREATE TABLE IF NOT EXISTS mart_rates (
    day                 DATE PRIMARY KEY,
    usd                 NUMERIC(18, 6),
    eur                 NUMERIC(18, 6),
    cny                 NUMERIC(18, 6),
    usd_change_day_pct  NUMERIC(10, 4),
    usd_change_week_pct NUMERIC(10, 4),
    is_filled           BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS monthly_cbr_report (
    month_start DATE NOT NULL,
    char_code   VARCHAR(10) NOT NULL,
    avg_rate    NUMERIC(18, 6) NOT NULL,
    min_rate    NUMERIC(18, 6) NOT NULL,
    max_rate    NUMERIC(18, 6) NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (month_start, char_code)
);
