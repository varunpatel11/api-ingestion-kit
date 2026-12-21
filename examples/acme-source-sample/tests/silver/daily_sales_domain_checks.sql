-- requires: acme_sample.silver.daily_sales
SELECT sale_date, store_id, product_id, currency, units
FROM acme_sample.silver.daily_sales
WHERE units < 0
   OR (currency IS NOT NULL AND currency NOT IN ('AUD', 'NZD'));
