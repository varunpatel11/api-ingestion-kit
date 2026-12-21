CREATE OR REPLACE MATERIALIZED VIEW acme_sample.silver.orders AS
WITH ranked AS (
    SELECT
        order_id,
        store_id,
        CAST(updated_at AS TIMESTAMP) AS updated_at,
        status,
        _extracted_at,
        _run_id,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY CAST(updated_at AS TIMESTAMP) DESC, _extracted_at DESC, _run_id DESC
        ) AS rn,
        COUNT(*) OVER (PARTITION BY order_id) AS observation_count
    FROM acme_sample.bronze.orders_raw
    WHERE order_id IS NOT NULL
)
SELECT
    order_id,
    store_id,
    updated_at,
    status,
    _extracted_at,
    _run_id,
    observation_count
FROM ranked
WHERE rn = 1;
