WITH base AS (
    SELECT * FROM {{ ref('stg_forex_quotes') }}
)
SELECT
    quote_id,
    pair,
    base_currency,
    quote_currency,
    quote_date,
    rate,
    daily_return,
    log_return,
    is_outlier,
    AVG(rate) OVER (
        PARTITION BY pair ORDER BY quote_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS ma_7d,
    AVG(rate) OVER (
        PARTITION BY pair ORDER BY quote_date
        ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
    ) AS ma_30d,
    STDDEV_SAMP(daily_return) OVER (
        PARTITION BY pair ORDER BY quote_date
        ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
    ) * SQRT(252) AS annualized_vol_30d,
    source,
    silver_processed_at
FROM base