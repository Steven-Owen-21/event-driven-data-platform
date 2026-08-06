"""Example natural language questions and their expected SQL translations.

Used by the AI Query Service to provide few-shot examples in the RAG prompt,
improving the LLM's accuracy when translating user questions to Athena SQL.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class QueryExample:
    """A single NL→SQL example pair for few-shot prompting."""

    question: str
    sql: str
    explanation: str


# ---------------------------------------------------------------------------
# Example NL→SQL pairs covering key analytics patterns
# ---------------------------------------------------------------------------

EXAMPLES: list[QueryExample] = [
    # 1. Daily revenue (simple aggregation with date filter)
    QueryExample(
        question="What was yesterday's total revenue?",
        sql=(
            "SELECT SUM(total_value) AS total_revenue\n"
            "FROM ecommerce_analytics.events\n"
            "WHERE event_type = 'order.placed'\n"
            "  AND year = YEAR(CURRENT_DATE - INTERVAL '1' DAY)\n"
            "  AND month = MONTH(CURRENT_DATE - INTERVAL '1' DAY)\n"
            "  AND day = DAY(CURRENT_DATE - INTERVAL '1' DAY)"
        ),
        explanation=(
            "Filters the events table to order.placed events from yesterday "
            "using partition keys for efficient scanning, then sums total_value."
        ),
    ),
    # 2. Category breakdown (join + group by)
    QueryExample(
        question="Which product category has the most returns this month?",
        sql=(
            "SELECT oi.category, COUNT(*) AS return_count\n"
            "FROM ecommerce_analytics.events e\n"
            "JOIN ecommerce_analytics.order_items oi ON e.order_id = oi.order_id\n"
            "WHERE e.event_type = 'inventory.updated'\n"
            "  AND e.year = YEAR(CURRENT_DATE)\n"
            "  AND e.month = MONTH(CURRENT_DATE)\n"
            "GROUP BY oi.category\n"
            "ORDER BY return_count DESC\n"
            "LIMIT 1"
        ),
        explanation=(
            "Joins events with order_items to get category detail, filters to "
            "inventory.updated events (returns) in the current month, groups by "
            "category and returns the top one."
        ),
    ),
    # 3. Customer tier analysis (group by + ordering)
    QueryExample(
        question="What is the average order value by customer tier?",
        sql=(
            "SELECT customer_tier, AVG(total_value) AS avg_order_value\n"
            "FROM ecommerce_analytics.events\n"
            "WHERE event_type = 'order.placed'\n"
            "GROUP BY customer_tier\n"
            "ORDER BY avg_order_value DESC"
        ),
        explanation=(
            "Calculates the mean order value for each loyalty tier by grouping "
            "order.placed events on customer_tier and computing AVG(total_value)."
        ),
    ),
    # 4. Time-series trend (daily aggregation over a period)
    QueryExample(
        question="Show me daily order counts for the last 7 days.",
        sql=(
            "SELECT year, month, day, COUNT(*) AS order_count\n"
            "FROM ecommerce_analytics.events\n"
            "WHERE event_type = 'order.placed'\n"
            "  AND timestamp >= CURRENT_TIMESTAMP - INTERVAL '7' DAY\n"
            "GROUP BY year, month, day\n"
            "ORDER BY year, month, day"
        ),
        explanation=(
            "Produces a daily time series of order volumes over the past week "
            "by grouping on the date partition keys."
        ),
    ),
    # 5. Cross-event join (correlating orders with shipments)
    QueryExample(
        question="What is the average time between an order being placed and shipped?",
        sql=(
            "SELECT AVG(\n"
            "  DATE_DIFF('hour', placed.timestamp, shipped.timestamp)\n"
            ") AS avg_fulfilment_hours\n"
            "FROM ecommerce_analytics.events placed\n"
            "JOIN ecommerce_analytics.events shipped\n"
            "  ON placed.order_id = shipped.order_id\n"
            "WHERE placed.event_type = 'order.placed'\n"
            "  AND shipped.event_type = 'order.shipped'"
        ),
        explanation=(
            "Self-joins the events table to correlate order.placed with "
            "order.shipped events on order_id, then computes the average "
            "fulfilment duration in hours."
        ),
    ),
    # 6. Revenue by region (geographic breakdown)
    QueryExample(
        question="What is the total revenue by source region this month?",
        sql=(
            "SELECT source_region, SUM(total_value) AS total_revenue\n"
            "FROM ecommerce_analytics.events\n"
            "WHERE event_type = 'order.placed'\n"
            "  AND year = YEAR(CURRENT_DATE)\n"
            "  AND month = MONTH(CURRENT_DATE)\n"
            "GROUP BY source_region\n"
            "ORDER BY total_revenue DESC"
        ),
        explanation=(
            "Aggregates order revenue by geographic region for the current month "
            "using partition keys to limit the data scanned."
        ),
    ),
    # 7. Top products (item-level aggregation)
    QueryExample(
        question="What are the top 5 best-selling products by quantity this week?",
        sql=(
            "SELECT oi.product_name, SUM(oi.quantity) AS total_quantity\n"
            "FROM ecommerce_analytics.order_items oi\n"
            "JOIN ecommerce_analytics.events e ON oi.order_id = e.order_id\n"
            "WHERE e.event_type = 'order.placed'\n"
            "  AND e.timestamp >= CURRENT_TIMESTAMP - INTERVAL '7' DAY\n"
            "GROUP BY oi.product_name\n"
            "ORDER BY total_quantity DESC\n"
            "LIMIT 5"
        ),
        explanation=(
            "Joins order_items with events to filter to recent orders, sums "
            "quantity per product, and returns the top 5 sellers."
        ),
    ),
]


def build_examples_context() -> str:
    """Build the examples section for RAG prompt injection.

    Returns a formatted text block with numbered NL→SQL examples that the
    LLM can use as few-shot references when translating new questions.
    """
    lines: list[str] = ["== Example Queries ==", ""]
    for idx, example in enumerate(EXAMPLES, start=1):
        lines.append(f"Example {idx}:")
        lines.append(f"  Question: {example.question}")
        lines.append("  SQL:")
        # Indent each SQL line for readability
        for sql_line in example.sql.split("\n"):
            lines.append(f"    {sql_line}")
        lines.append(f"  Explanation: {example.explanation}")
        lines.append("")
    return "\n".join(lines)
