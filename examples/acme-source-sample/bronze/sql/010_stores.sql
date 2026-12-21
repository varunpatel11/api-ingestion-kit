CREATE EXTERNAL TABLE IF NOT EXISTS acme_sample.bronze.stores_raw (
    store_id STRING,
    name STRING,
    region STRING,
    currency STRING,
    _run_id STRING,
    _run_date STRING,
    _extracted_at STRING,
    _batch_id STRING,
    _window_start STRING,
    _window_end STRING
)
USING JSON
LOCATION 's3://acme-source-sample-landing/bronze/stores/';
