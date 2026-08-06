"""Glue Data Catalog schema context for AI Query Service RAG prompt construction.

Provides structured table definitions including column names, types, and descriptions
that are injected into the Bedrock prompt so the LLM can generate accurate Athena SQL.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class ColumnDefinition:
    """A single column in a Glue Data Catalog table."""

    name: str
    data_type: str
    description: str
    is_partition_key: bool = False


@dataclass(frozen=True)
class TableDefinition:
    """A table registered in the Glue Data Catalog."""

    name: str
    database: str
    description: str
    columns: list[ColumnDefinition] = field(default_factory=list)

    def to_prompt_section(self) -> str:
        """Render this table as a text block suitable for inclusion in a RAG prompt."""
        lines: list[str] = [
            f"Table: {self.database}.{self.name}",
            f"Description: {self.description}",
            "Columns:",
        ]
        for col in self.columns:
            partition_marker = " [PARTITION KEY]" if col.is_partition_key else ""
            lines.append(f"  - {col.name} ({col.data_type}): {col.description}{partition_marker}")
        return "\n".join(lines)


# ---------------------------------------------------------------------------
# Glue Data Catalog table definitions for the ecommerce_analytics database
# ---------------------------------------------------------------------------

GLUE_DATABASE = "ecommerce_analytics"

EVENTS_TABLE = TableDefinition(
    name="events",
    database=GLUE_DATABASE,
    description=(
        "Core e-commerce events stored in Parquet format, partitioned by date and "
        "event type. Contains order, payment, shipment, and inventory events."
    ),
    columns=[
        ColumnDefinition(
            name="event_id",
            data_type="string",
            description="Unique identifier for each event",
        ),
        ColumnDefinition(
            name="event_type",
            data_type="string",
            description=(
                "Type of domain event: order.placed, order.shipped, "
                "payment.processed, inventory.updated"
            ),
            is_partition_key=True,
        ),
        ColumnDefinition(
            name="order_id",
            data_type="string",
            description="Order reference (format: ORD-XXXXXXXX)",
        ),
        ColumnDefinition(
            name="customer_id",
            data_type="string",
            description="Customer reference (format: CUS-XXXXXXXX)",
        ),
        ColumnDefinition(
            name="customer_tier",
            data_type="string",
            description="Customer loyalty tier: bronze, silver, gold, or platinum",
        ),
        ColumnDefinition(
            name="total_value",
            data_type="double",
            description="Monetary value of the event in the specified currency (GBP)",
        ),
        ColumnDefinition(
            name="currency",
            data_type="string",
            description="ISO currency code (GBP, EUR, USD)",
        ),
        ColumnDefinition(
            name="item_count",
            data_type="int",
            description="Number of line items associated with the event",
        ),
        ColumnDefinition(
            name="source_region",
            data_type="string",
            description="Geographic region where the event originated",
        ),
        ColumnDefinition(
            name="timestamp",
            data_type="timestamp",
            description="ISO-8601 timestamp when the event occurred",
        ),
        ColumnDefinition(
            name="year",
            data_type="int",
            description="Partition key: year extracted from timestamp (e.g. 2024)",
            is_partition_key=True,
        ),
        ColumnDefinition(
            name="month",
            data_type="int",
            description="Partition key: month extracted from timestamp (1-12)",
            is_partition_key=True,
        ),
        ColumnDefinition(
            name="day",
            data_type="int",
            description="Partition key: day of month extracted from timestamp (1-31)",
            is_partition_key=True,
        ),
    ],
)

ORDER_ITEMS_TABLE = TableDefinition(
    name="order_items",
    database=GLUE_DATABASE,
    description=(
        "Individual line items within orders. Join to events table on order_id "
        "for item-level analytics such as category breakdowns and product performance."
    ),
    columns=[
        ColumnDefinition(
            name="order_id",
            data_type="string",
            description="Foreign key to events.order_id (format: ORD-XXXXXXXX)",
        ),
        ColumnDefinition(
            name="product_id",
            data_type="string",
            description="Unique product identifier",
        ),
        ColumnDefinition(
            name="product_name",
            data_type="string",
            description="Human-readable product name",
        ),
        ColumnDefinition(
            name="category",
            data_type="string",
            description="Product category (e.g. Electronics, Clothing, Home & Garden)",
        ),
        ColumnDefinition(
            name="quantity",
            data_type="int",
            description="Number of units of this product in the order",
        ),
        ColumnDefinition(
            name="unit_price",
            data_type="double",
            description="Price per unit in GBP",
        ),
        ColumnDefinition(
            name="timestamp",
            data_type="timestamp",
            description="ISO-8601 timestamp when the line item was recorded",
        ),
    ],
)

# All tables available in the analytics database
CATALOG_TABLES: list[TableDefinition] = [EVENTS_TABLE, ORDER_ITEMS_TABLE]


def build_schema_context() -> str:
    """Build the complete schema context string for RAG prompt injection.

    Returns a formatted text block describing all tables, columns, types,
    and descriptions in the Glue Data Catalog so the LLM can write accurate SQL.
    """
    sections: list[str] = [
        "== Glue Data Catalog Schema Context ==",
        f"Database: {GLUE_DATABASE}",
        "",
    ]
    for table in CATALOG_TABLES:
        sections.append(table.to_prompt_section())
        sections.append("")  # blank line between tables

    sections.append("Notes:")
    sections.append("- Data is stored in Apache Parquet format on S3.")
    sections.append("- The events table is partitioned by year, month, day, and event_type.")
    sections.append("- Use partition keys in WHERE clauses to minimise data scanned.")
    sections.append("- Join events and order_items on order_id for item-level analysis.")
    sections.append("- All monetary values are in GBP unless otherwise stated.")
    return "\n".join(sections)
