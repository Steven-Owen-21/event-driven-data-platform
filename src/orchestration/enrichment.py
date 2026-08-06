"""Order enrichment Lambda for Step Functions orchestration.

Enriches a validated order with additional context: customer tier
metadata, product category classifications, and regional data.

Publishes success/failure events to EventBridge for observability.

Requirements: 4.1, 4.3
"""

import json
import logging
import os
from datetime import UTC, datetime
from typing import Any

import boto3

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Environment variables
EVENT_BUS_NAME = os.environ.get("EVENT_BUS_NAME", "ecommerce-analytics")

# Customer tier metadata — enrichment data that would come from a CRM or
# customer service in production. Static lookup for portfolio demonstration.
CUSTOMER_TIER_METADATA: dict[str, dict[str, Any]] = {
    "bronze": {
        "discount_percentage": 0,
        "priority": "standard",
        "support_level": "basic",
        "free_shipping_threshold": 100.0,
    },
    "silver": {
        "discount_percentage": 5,
        "priority": "standard",
        "support_level": "standard",
        "free_shipping_threshold": 75.0,
    },
    "gold": {
        "discount_percentage": 10,
        "priority": "high",
        "support_level": "premium",
        "free_shipping_threshold": 50.0,
    },
    "platinum": {
        "discount_percentage": 15,
        "priority": "critical",
        "support_level": "dedicated",
        "free_shipping_threshold": 0.0,
    },
}

# Product category classifications for analytics
CATEGORY_CLASSIFICATIONS: dict[str, dict[str, str]] = {
    "electronics": {"department": "technology", "margin_band": "high"},
    "clothing": {"department": "fashion", "margin_band": "medium"},
    "food": {"department": "grocery", "margin_band": "low"},
    "books": {"department": "media", "margin_band": "low"},
    "home": {"department": "lifestyle", "margin_band": "medium"},
    "sports": {"department": "lifestyle", "margin_band": "medium"},
    "toys": {"department": "entertainment", "margin_band": "medium"},
    "beauty": {"department": "health", "margin_band": "high"},
    "garden": {"department": "lifestyle", "margin_band": "medium"},
    "automotive": {"department": "technology", "margin_band": "high"},
}

# Default classification for unrecognised categories
DEFAULT_CATEGORY_CLASSIFICATION: dict[str, str] = {
    "department": "general",
    "margin_band": "medium",
}

# Region metadata for analytics and logistics
REGION_METADATA: dict[str, dict[str, Any]] = {
    "uk-south": {
        "warehouse": "london-dc1",
        "timezone": "Europe/London",
        "shipping_zone": "domestic",
        "vat_rate": 0.20,
    },
    "uk-north": {
        "warehouse": "manchester-dc1",
        "timezone": "Europe/London",
        "shipping_zone": "domestic",
        "vat_rate": 0.20,
    },
    "eu-west": {
        "warehouse": "dublin-dc1",
        "timezone": "Europe/Dublin",
        "shipping_zone": "international",
        "vat_rate": 0.23,
    },
    "eu-central": {
        "warehouse": "frankfurt-dc1",
        "timezone": "Europe/Berlin",
        "shipping_zone": "international",
        "vat_rate": 0.19,
    },
    "us-east": {
        "warehouse": "virginia-dc1",
        "timezone": "America/New_York",
        "shipping_zone": "international",
        "vat_rate": 0.0,
    },
}

DEFAULT_REGION_METADATA: dict[str, Any] = {
    "warehouse": "default-dc1",
    "timezone": "UTC",
    "shipping_zone": "international",
    "vat_rate": 0.20,
}


class OrderEnrichmentError(Exception):
    """Raised when order enrichment fails.

    Attributes:
        order_id: The order ID that failed enrichment.
        reason: Description of the enrichment failure.
    """

    def __init__(self, order_id: str, reason: str):
        self.order_id = order_id
        self.reason = reason
        super().__init__(f"Order enrichment failed for '{order_id}': {reason}")


def _publish_event(
    client: Any,
    detail_type: str,
    detail: dict[str, Any],
    source: str = "ecommerce.orchestration.enrichment",
) -> None:
    """Publish an observability event to EventBridge.

    Args:
        client: boto3 EventBridge client.
        detail_type: Event detail type.
        detail: Event payload dictionary.
        source: EventBridge source identifier.
    """
    try:
        client.put_events(
            Entries=[
                {
                    "Source": source,
                    "DetailType": detail_type,
                    "Detail": json.dumps(detail, default=str),
                    "EventBusName": EVENT_BUS_NAME,
                    "Time": datetime.now(UTC),
                }
            ]
        )
    except Exception as e:
        logger.warning(
            "Failed to publish observability event",
            extra={"detail_type": detail_type, "error": str(e)},
        )


def enrich_customer_tier(customer_tier: str) -> dict[str, Any]:
    """Look up enrichment metadata for the customer tier.

    Args:
        customer_tier: The customer's tier (bronze, silver, gold, platinum).

    Returns:
        Dict with tier metadata including discount, priority, and support level.
    """
    tier_lower = customer_tier.lower()
    return CUSTOMER_TIER_METADATA.get(tier_lower, CUSTOMER_TIER_METADATA["bronze"])


def enrich_item_categories(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Enrich order items with category classification metadata.

    Adds department and margin_band to each item based on its category.

    Args:
        items: List of order item dictionaries.

    Returns:
        List of enriched item dictionaries with classification data added.
    """
    enriched_items: list[dict[str, Any]] = []

    for item in items:
        enriched_item = dict(item)
        category = item.get("category", "").lower()
        classification = CATEGORY_CLASSIFICATIONS.get(category, DEFAULT_CATEGORY_CLASSIFICATION)
        enriched_item["classification"] = classification
        enriched_items.append(enriched_item)

    return enriched_items


def enrich_region(source_region: str) -> dict[str, Any]:
    """Look up enrichment metadata for the source region.

    Args:
        source_region: The order's source region identifier.

    Returns:
        Dict with region metadata including warehouse, timezone, and VAT rate.
    """
    region_lower = source_region.lower()
    return REGION_METADATA.get(region_lower, DEFAULT_REGION_METADATA)


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Lambda handler for the EnrichOrder Step Functions task.

    Enriches the order with:
    - Customer tier metadata (discount, priority, support level)
    - Product category classifications (department, margin band)
    - Regional data (warehouse, timezone, shipping zone, VAT)

    Args:
        event: Step Functions state input with validated order data.
        context: Lambda context object.

    Returns:
        Dict with enriched order and enrichment metadata for the next state.

    Raises:
        OrderEnrichmentError: If enrichment fails (caught by Step Functions
            catch block for routing to error handler).
    """
    eventbridge_client = boto3.client("events")

    order = event.get("order", event)
    order_id = order.get("order_id", "unknown")

    logger.info(
        "Enriching order",
        extra={"order_id": order_id},
    )

    try:
        # Enrich customer tier
        customer_tier = order.get("customer_tier", "bronze")
        tier_metadata = enrich_customer_tier(customer_tier)

        # Enrich item categories
        items = order.get("items", [])
        if not isinstance(items, list):
            raise OrderEnrichmentError(
                order_id=order_id,
                reason="Order items is not a list",
            )
        enriched_items = enrich_item_categories(items)

        # Enrich region
        source_region = order.get("source_region", "")
        region_metadata = enrich_region(source_region)

        # Build enrichment result
        enrichment_timestamp = datetime.now(UTC).isoformat()
        enrichment_data = {
            "customer_tier_metadata": tier_metadata,
            "region_metadata": region_metadata,
            "enriched_at": enrichment_timestamp,
        }

        # Build enriched order (original order with enriched items)
        enriched_order = dict(order)
        enriched_order["items"] = enriched_items

        # Publish success event
        _publish_event(
            client=eventbridge_client,
            detail_type="order.enrichment.succeeded",
            detail={
                "order_id": order_id,
                "customer_tier": customer_tier,
                "source_region": source_region,
                "items_enriched": len(enriched_items),
                "timestamp": enrichment_timestamp,
            },
        )

        logger.info(
            "Order enrichment succeeded",
            extra={
                "order_id": order_id,
                "items_enriched": len(enriched_items),
            },
        )

        # Return enriched state for the next step
        return {
            "order": enriched_order,
            "validation": event.get("validation", {}),
            "enrichment": enrichment_data,
        }

    except OrderEnrichmentError:
        raise
    except Exception as e:
        logger.error(
            "Unexpected error during order enrichment",
            extra={"order_id": order_id, "error": str(e)},
            exc_info=True,
        )
        _publish_event(
            client=eventbridge_client,
            detail_type="order.enrichment.failed",
            detail={
                "order_id": order_id,
                "error": str(e),
                "error_type": "UnexpectedError",
                "timestamp": datetime.now(UTC).isoformat(),
            },
        )
        raise OrderEnrichmentError(
            order_id=order_id,
            reason=f"Unexpected error: {str(e)}",
        )
