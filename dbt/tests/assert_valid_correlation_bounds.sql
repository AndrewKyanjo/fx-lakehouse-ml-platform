SELECT *
FROM {{ ref('mart_currency_correlations') }}
WHERE return_correlation < -1.0001 OR return_correlation > 1.0001