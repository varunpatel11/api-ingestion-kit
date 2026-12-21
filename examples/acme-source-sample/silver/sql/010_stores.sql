CREATE OR REPLACE MATERIALIZED VIEW acme_sample.silver.stores AS
WITH ranked AS (
    SELECT
        store_id,
        name,
        region,
        currency,
        _extracted_at,
        _run_id,
        ROW_NUMBER() OVER (
            PARTITION BY store_id
            ORDER BY _extracted_at DESC, _run_id DESC
        ) AS rn,
        COUNT(*) OVER (PARTITION BY store_id) AS observation_count
    FROM acme_sample.bronze.stores_raw
    WHERE store_id IS NOT NULL
)
SELECT
    store_id,
    name,
    region,
    currency,
    _extracted_at,
    _run_id,
    observation_count
FROM ranked
WHERE rn = 1;
