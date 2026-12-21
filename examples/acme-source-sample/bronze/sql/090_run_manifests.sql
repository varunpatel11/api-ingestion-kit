CREATE EXTERNAL TABLE IF NOT EXISTS acme_sample.bronze.run_manifests (
    dataset STRING,
    source STRING,
    run_date STRING,
    run_id STRING,
    outcome STRING,
    units_planned INT,
    landed INT,
    skipped_existing INT,
    empty INT,
    failed INT,
    rows BIGINT,
    calls INT,
    quota_calls INT
)
USING JSON
LOCATION 's3://acme-source-sample-landing/_runs/';
