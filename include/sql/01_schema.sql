-- 01_schema.sql : layers + tables (run once; safe to re-run)
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS mart;

-- RAW: faithful copy of BNM wide snapshot (last 5 years only)
CREATE TABLE IF NOT EXISTS raw.bnm_exchange_rates (
    rate_date   DATE NOT NULL,
    rate_type   TEXT NOT NULL CHECK (rate_type IN ('buying','selling','middle')),
    usd NUMERIC(18,6),
    eur NUMERIC(18,6),
    jpy NUMERIC(18,6),
    gbp NUMERIC(18,6),
    sgd NUMERIC(18,6),
    aud NUMERIC(18,6),
    cad NUMERIC(18,6),
    cny NUMERIC(18,6),
    chf NUMERIC(18,6),
    thb NUMERIC(18,6),
    idr NUMERIC(18,6),
    vnd NUMERIC(18,6),
    khr NUMERIC(18,6),
    mmk NUMERIC(18,6),
    php NUMERIC(18,6),
    bnd NUMERIC(18,6),
    krw NUMERIC(18,6),
    hkd NUMERIC(18,6),
    twd NUMERIC(18,6),
    inr NUMERIC(18,6),
    pkr NUMERIC(18,6),
    npr NUMERIC(18,6),
    sar NUMERIC(18,6),
    aed NUMERIC(18,6),
    egp NUMERIC(18,6),
    nzd NUMERIC(18,6),
    xdr NUMERIC(18,6),
    _loaded_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (rate_date, rate_type)
);

-- MART
CREATE TABLE IF NOT EXISTS mart.dim_currency (
    currency_code TEXT PRIMARY KEY,
    currency_name TEXT NOT NULL,
    quote_unit    INT  NOT NULL DEFAULT 1   -- verify vs BNM site (e.g. JPY per 100?)
);

INSERT INTO mart.dim_currency (currency_code, currency_name) VALUES
    ('USD','US Dollar'),('SGD','Singapore Dollar'),('EUR','Euro'),
    ('GBP','British Pound'),('CNY','Chinese Yuan'),('JPY','Japanese Yen')
ON CONFLICT (currency_code) DO NOTHING;

CREATE TABLE IF NOT EXISTS mart.fact_buying_rate (
    rate_date DATE NOT NULL,
    currency_code TEXT NOT NULL REFERENCES mart.dim_currency,
    rate NUMERIC(18,6) NOT NULL,
    _loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (rate_date, currency_code)
);
CREATE TABLE IF NOT EXISTS mart.fact_selling_rate (LIKE mart.fact_buying_rate INCLUDING ALL);
CREATE TABLE IF NOT EXISTS mart.fact_middle_rate  (LIKE mart.fact_buying_rate INCLUDING ALL);

-- One view for Power BI
CREATE OR REPLACE VIEW mart.v_exchange_rates AS
SELECT k.rate_date, k.currency_code, c.currency_name,
       b.rate AS buying_rate, s.rate AS selling_rate, m.rate AS middle_rate
FROM (SELECT rate_date, currency_code FROM mart.fact_buying_rate
      UNION SELECT rate_date, currency_code FROM mart.fact_selling_rate
      UNION SELECT rate_date, currency_code FROM mart.fact_middle_rate) k
JOIN mart.dim_currency c USING (currency_code)
LEFT JOIN mart.fact_buying_rate  b USING (rate_date, currency_code)
LEFT JOIN mart.fact_selling_rate s USING (rate_date, currency_code)
LEFT JOIN mart.fact_middle_rate  m USING (rate_date, currency_code);
