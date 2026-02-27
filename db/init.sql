CREATE TABLE IF NOT EXISTS stock_ohlc (
  date   TIMESTAMPTZ NOT NULL,
  symbol TEXT NOT NULL,
  open   DOUBLE PRECISION,
  high   DOUBLE PRECISION,
  low    DOUBLE PRECISION,
  close  DOUBLE PRECISION,
  volume BIGINT,
  CONSTRAINT stock_ohlc_symbol_date_uniq UNIQUE (symbol, date)
);

CREATE INDEX IF NOT EXISTS idx_stock_ohlc_symbol_date
ON stock_ohlc (symbol, date);

-- analytics view
--rolling featured view
CREATE OR REPLACE VIEW stock_features AS
SELECT
  date,
  symbol,
  open, high, low, close, volume,

  (close / LAG(close) OVER (PARTITION BY symbol ORDER BY date) - 1)
    AS return_1,

  AVG(close)
    OVER (PARTITION BY symbol ORDER BY date
          ROWS BETWEEN 11 PRECEDING AND CURRENT ROW)
    AS sma_12,

  STDDEV_SAMP(
    close / LAG(close)
    OVER (PARTITION BY symbol ORDER BY date) - 1
  )
    OVER (PARTITION BY symbol ORDER BY date
          ROWS BETWEEN 11 PRECEDING AND CURRENT ROW)
    AS vol_12
FROM stock_ohlc;