CREATE EXTERNAL TABLE IF NOT EXISTS acme_sample.bronze.products_raw (
    product_id STRING,
    sku STRING,
    title STRING,
    category STRING,
    _run_id STRING,
    _run_date STRING,
    _extracted_at STRING,
    _batch_id STRING,
    _window_start STRING,
    _window_end STRING
)
USING JSON
LOCATION 's3://acme-source-sample-landing/bronze/products/';
