-- Revenue by Product Category
-- Breaks down revenue by product category from order line items.
-- Table: ecommerce_analytics.order_items (item-level detail from raw events)
--
-- Note: This query assumes a Glue-crawled order_items table with columns:
--   order_id, product_id, product_name, category, quantity, unit_price, timestamp
-- The items table is derived from the nested 'items' array in order.placed events.

SELECT
    category,
    COUNT(DISTINCT order_id) AS order_count,
    SUM(quantity) AS total_units_sold,
    SUM(quantity * unit_price) AS total_revenue,
    ROUND(AVG(unit_price), 2) AS avg_unit_price
FROM
    ecommerce_analytics.order_items
WHERE
    DATE(timestamp) >= CURRENT_DATE - INTERVAL '30' DAY
GROUP BY
    category
ORDER BY
    total_revenue DESC;
