CREATE OR REPLACE MATERIALIZED VIEW acme_sample.silver.products AS
WITH ranked AS (
    SELECT
        product_id,
        sku,
        title,
        category,
        _extracted_at,
        _run_id,
        ROW_NUMBER() OVER (
            PARTITION BY product_id
            ORDER BY _extracted_at DESC, _run_id DESC
        ) AS rn,
        COUNT(*) OVER (PARTITION BY product_id) AS observation_count
    FROM acme_sample.bronze.products_raw
    WHERE product_id IS NOT NULL
)
SELECT
    product_id,
    sku,
    title,
    category,
    _extracted_at,
    _run_id,
    observation_count
FROM ranked
WHERE rn = 1;
