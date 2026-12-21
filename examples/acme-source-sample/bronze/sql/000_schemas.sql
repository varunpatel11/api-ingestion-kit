CREATE SCHEMA IF NOT EXISTS acme_sample.bronze COMMENT 'Raw JSONL landing layer for acme_sample';
CREATE SCHEMA IF NOT EXISTS acme_sample.silver COMMENT 'Typed deduplicated silver layer for acme_sample';
