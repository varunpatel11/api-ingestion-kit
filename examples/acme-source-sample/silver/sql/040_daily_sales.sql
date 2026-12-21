CREATE OR REPLACE MATERIALIZED VIEW acme_sample.silver.daily_sales AS
WITH ranked AS (
    SELECT
        TRY_CAST(sale_date AS DATE) AS sale_date,
        store_id,
        product_id,
        currency,
        TRY_CAST(units AS BIGINT) AS units,
        TRY_CAST(net_sales AS DECIMAL(18, 2)) AS net_sales,
        _extracted_at,
        _run_id,
        CASE
            WHEN currency IS NULL THEN 'missing_currency'
            ELSE NULL
        END AS dq_flags,
        ROW_NUMBER() OVER (
            PARTITION BY sale_date, store_id, product_id
            ORDER BY _extracted_at DESC, _run_id DESC
        ) AS rn,
        COUNT(*) OVER (PARTITION BY sale_date, store_id, product_id) AS observation_count
    FROM acme_sample.bronze.daily_sales_raw
    WHERE sale_date IS NOT NULL AND store_id IS NOT NULL AND product_id IS NOT NULL
)
SELECT
    sale_date,
    store_id,
    product_id,
    currency,
    units,
    net_sales,
    dq_flags,
    _extracted_at,
    _run_id,
    observation_count
FROM ranked
WHERE rn = 1;
