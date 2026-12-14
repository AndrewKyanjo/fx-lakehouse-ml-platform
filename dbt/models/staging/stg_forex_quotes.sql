SELECT
    MD5(pair || '-' || quote_date::TEXT) AS quote_id,
    pair,
    base_currency,
    quote_currency,
    quote_date::DATE AS quote_date,
    rate::DOUBLE PRECISION AS rate,
    prev_rate::DOUBLE PRECISION AS prev_rate,
    daily_return::DOUBLE PRECISION AS daily_return,
    log_return::DOUBLE PRECISION AS log_return,
    is_outlier::BOOLEAN AS is_outlier,
    source,
    batch_id,
    ingested_at,
    silver_processed_at
FROM {{ source('silver', 'forex_quotes') }}
WHERE rate > 0