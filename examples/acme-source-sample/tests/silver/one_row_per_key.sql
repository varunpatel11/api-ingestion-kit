-- requires: acme_sample.silver.stores, acme_sample.silver.products, acme_sample.silver.orders, acme_sample.silver.daily_sales
SELECT 'stores' AS tbl, store_id AS k FROM acme_sample.silver.stores GROUP BY store_id HAVING COUNT(*) > 1
UNION ALL
SELECT 'products' AS tbl, product_id AS k FROM acme_sample.silver.products GROUP BY product_id HAVING COUNT(*) > 1
UNION ALL
SELECT 'orders' AS tbl, order_id AS k FROM acme_sample.silver.orders GROUP BY order_id HAVING COUNT(*) > 1
UNION ALL
SELECT 'daily_sales' AS tbl, CONCAT(CAST(sale_date AS VARCHAR), '|', store_id, '|', product_id) AS k
FROM acme_sample.silver.daily_sales
GROUP BY sale_date, store_id, product_id
HAVING COUNT(*) > 1;
