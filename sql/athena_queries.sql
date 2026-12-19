-- Amazon Athena query examples over Glue Data Catalog tables created by Terraform.
-- All partitioned tables use Athena Partition Projection on `dt` (yyyy-MM-dd),
-- so no MSCK REPAIR TABLE is required and WHERE dt predicates prune S3 scans directly.

-- 1. Partition-pruned daily net revenue by category and country
SELECT
    dt,
    category,
    shipping_country,
    order_count,
    unique_customers,
    gross_revenue,
    refunded_revenue,
    net_revenue
FROM lakehouse_gold.mart_daily_revenue
WHERE dt BETWEEN '2026-03-08' AND '2026-03-10'
ORDER BY dt, net_revenue DESC;

-- 2. Clickstream conversion funnel trend (desktop vs mobile vs tablet)
SELECT
    dt,
    device,
    page_views,
    add_to_carts,
    checkout_starts,
    purchases,
    conversion_rate
FROM lakehouse_gold.mart_daily_funnel
WHERE dt >= '2026-03-06'
ORDER BY dt, device;

-- 3. Star-schema join: top products by completed revenue over a pruned date window
SELECT
    p.category,
    p.product_id,
    d.day_of_week,
    d.is_weekend,
    COUNT(f.order_id) AS completed_orders,
    ROUND(SUM(f.gross_amount), 2) AS total_revenue
FROM lakehouse_gold.fct_orders f
JOIN lakehouse_gold.dim_products p
    ON f.product_key = p.product_key
JOIN lakehouse_gold.dim_date d
    ON f.date_key = d.date_key
WHERE f.dt BETWEEN '2026-03-06' AND '2026-03-10'
  AND f.status = 'completed'
GROUP BY p.category, p.product_id, d.day_of_week, d.is_weekend
ORDER BY total_revenue DESC
LIMIT 15;

-- 4. Late-arriving / promo impact check using bronze vs gold fact partition
SELECT
    has_promo,
    COUNT(*) AS orders,
    ROUND(AVG(gross_amount), 2) AS avg_order_value,
    ROUND(SUM(gross_amount), 2) AS total_gross_amount
FROM lakehouse_gold.fct_orders
WHERE dt BETWEEN '2026-03-06' AND '2026-03-10'
  AND status = 'completed'
GROUP BY has_promo;

-- 5. Spot-check Bronze deduplication (should return 0 rows)
SELECT
    order_id,
    COUNT(*) AS occurrences
FROM lakehouse_bronze.orders
WHERE dt BETWEEN '2026-03-06' AND '2026-03-10'
GROUP BY order_id
HAVING COUNT(*) > 1;
