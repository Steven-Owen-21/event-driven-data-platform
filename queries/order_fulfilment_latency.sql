-- Order Fulfilment Latency
-- Calculates the time between order.placed and order.shipped events.
-- Tables: ecommerce_analytics.events (partitioned by year/month/day/event_type)
--
-- Joins placed and shipped events on order_id to compute fulfilment duration.

SELECT
    placed.order_id,
    placed.timestamp AS placed_at,
    shipped.timestamp AS shipped_at,
    DATE_DIFF('hour', placed.timestamp, shipped.timestamp) AS fulfilment_hours,
    DATE_DIFF('minute', placed.timestamp, shipped.timestamp) AS fulfilment_minutes
FROM
    ecommerce_analytics.events AS placed
INNER JOIN
    ecommerce_analytics.events AS shipped
    ON placed.order_id = shipped.order_id
WHERE
    placed.event_type = 'order.placed'
    AND shipped.event_type = 'order.shipped'
    AND placed.timestamp >= CURRENT_TIMESTAMP - INTERVAL '30' DAY
ORDER BY
    placed.timestamp DESC;
