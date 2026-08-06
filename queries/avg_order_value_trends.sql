-- Average Order Value Trends
-- Shows daily average order value over time to identify trends.
-- Table: ecommerce_analytics.events (partitioned by year/month/day/event_type)

SELECT
    year,
    month,
    day,
    DATE(timestamp) AS order_date,
    COUNT(*) AS order_count,
    ROUND(AVG(total_value), 2) AS avg_order_value,
    ROUND(MIN(total_value), 2) AS min_order_value,
    ROUND(MAX(total_value), 2) AS max_order_value,
    ROUND(SUM(total_value), 2) AS total_revenue,
    currency
FROM
    ecommerce_analytics.events
WHERE
    event_type = 'order.placed'
    AND DATE(timestamp) >= CURRENT_DATE - INTERVAL '90' DAY
GROUP BY
    year, month, day, DATE(timestamp), currency
ORDER BY
    order_date DESC;
