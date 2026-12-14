WITH ranked AS (
    SELECT
        pair,
        quote_date,
        rate,
        daily_return,
        is_outlier,
        annualized_vol_30d,
        ROW_NUMBER() OVER (PARTITION BY pair ORDER BY quote_date DESC) AS rn
    FROM {{ ref('mart_forex_daily_summary') }}
),
stats AS (
    SELECT
        pair,
        COUNT(*) AS total_trading_days,
        AVG(rate) AS avg_rate_all_time,
        MIN(rate) AS min_rate_all_time,
        MAX(rate) AS max_rate_all_time,
        STDDEV_SAMP(daily_return) * SQRT(252) AS historical_annualized_vol,
        SUM(CASE WHEN is_outlier THEN 1 ELSE 0 END) AS outlier_days
    FROM {{ ref('mart_forex_daily_summary') }}
    GROUP BY pair
)
SELECT
    s.pair,
    r.quote_date AS latest_quote_date,
    r.rate AS latest_rate,
    r.annualized_vol_30d AS current_30d_vol,
    s.historical_annualized_vol,
    CASE
        WHEN r.annualized_vol_30d > s.historical_annualized_vol * 1.25 THEN 'HIGH'
        WHEN r.annualized_vol_30d < s.historical_annualized_vol * 0.75 THEN 'LOW'
        ELSE 'NORMAL'
    END AS volatility_regime,
    s.avg_rate_all_time,
    s.min_rate_all_time,
    s.max_rate_all_time,
    s.outlier_days,
    s.total_trading_days
FROM stats s
JOIN ranked r ON s.pair = r.pair AND r.rn = 1