-- Daily Order Volume and Revenue
-- Returns daily order count and total revenue for the last 30 days.
-- Table: ecommerce_analytics.events (partitioned by year/month/day/event_type)

SELECT
    year,
    month,
    day,
    DATE(timestamp) AS order_date,
    COUNT(*) AS order_count,
    SUM(total_value) AS total_revenue,
    currency
FROM
    ecommerce_analytics.events
WHERE
    event_type = 'order.placed'
    AND DATE(timestamp) >= CURRENT_DATE - INTERVAL '30' DAY
GROUP BY
    year, month, day, DATE(timestamp), currency
ORDER BY
    order_date DESC;
