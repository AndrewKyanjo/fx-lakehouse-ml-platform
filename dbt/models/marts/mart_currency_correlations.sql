WITH returns AS (
    SELECT pair, quote_date, daily_return
    FROM {{ ref('stg_forex_quotes') }}
    WHERE daily_return IS NOT NULL
)
SELECT
    a.pair AS pair_a,
    b.pair AS pair_b,
    CORR(a.daily_return, b.daily_return) AS return_correlation,
    COUNT(*) AS overlapping_days
FROM returns a
JOIN returns b
    ON a.quote_date = b.quote_date
    AND a.pair <= b.pair
GROUP BY a.pair, b.pair