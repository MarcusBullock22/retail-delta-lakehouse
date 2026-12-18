-- Replace s3://example/retail with the configured output prefix.
SELECT month, region, SUM(orders) AS orders, SUM(units) AS units,
       SUM(revenue) AS revenue_usd, ROUND(SUM(revenue)/SUM(orders), 2) AS average_order_usd
FROM delta.`s3://example/retail/gold_daily`
GROUP BY month, region ORDER BY month, region;

SELECT outcome, COUNT(*) AS rejected
FROM delta.`s3://example/retail/quarantine`
GROUP BY outcome ORDER BY rejected DESC;

SELECT completed_at, run_id, counts, versions, revenue_usd
FROM delta.`s3://example/retail/runs` ORDER BY completed_at DESC;

DESCRIBE HISTORY delta.`s3://example/retail/gold_daily`;
