CREATE EXTERNAL TABLE IF NOT EXISTS acme_sample.bronze.daily_sales_raw (
    sale_date STRING,
    store_id STRING,
    product_id STRING,
    currency STRING,
    units STRING,
    net_sales STRING,
    _store_region STRING,
    _run_id STRING,
    _run_date STRING,
    _extracted_at STRING,
    _batch_id STRING,
    _window_start STRING,
    _window_end STRING
)
USING JSON
LOCATION 's3://acme-source-sample-landing/bronze/daily_sales/';
