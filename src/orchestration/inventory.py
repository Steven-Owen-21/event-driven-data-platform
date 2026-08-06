"""Inventory reservation Lambda for Step Functions orchestration.

Reserves inventory for order line items as part of the parallel
processing state in the order-processing-workflow.

Publishes success/failure events to EventBridge for observability.

Requirements: 4.1, 4.3
"""

import json
import logging
import os
import uuid
from datetime import UTC, datetime
from typing import Any

import boto3

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Environment variables
EVENT_BUS_NAME = os.environ.get("EVENT_BUS_NAME", "ecommerce-analytics")


class InventoryReservationError(Exception):
    """Raised when inventory reservation fails.

    Attributes:
        order_id: The order ID for which reservation failed.
        reason: Description of the failure.
        failed_items: List of item product_ids that could not be reserved.
    """

    def __init__(self, order_id: str, reason: str, failed_items: list[str] | None = None):
        self.order_id = order_id
        self.reason = reason
        self.failed_items = failed_items or []
        super().__init__(f"Inventory reservation failed for order '{order_id}': {reason}")


def _publish_event(
    client: Any,
    detail_type: str,
    detail: dict[str, Any],
    source: str = "ecommerce.orchestration.inventory",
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


def reserve_inventory(order: dict[str, Any]) -> dict[str, Any]:
    """Reserve inventory for all items in the order.

    In a production system this would call an inventory management
    service or database to atomically reserve stock. For this portfolio
    demonstration, it simulates successful reservation with generated
    reservation IDs per item.

    Args:
        order: The order dictionary containing items list.

    Returns:
        Dict with reservation result including per-item reservation IDs.

    Raises:
        InventoryReservationError: If items are missing or invalid.
    """
    order_id = order.get("order_id", "unknown")
    items = order.get("items")

    if items is None:
        raise InventoryReservationError(
            order_id=order_id,
            reason="Missing items in order",
        )

    if not isinstance(items, list):
        raise InventoryReservationError(
            order_id=order_id,
            reason="items must be a list",
        )

    if len(items) == 0:
        raise InventoryReservationError(
            order_id=order_id,
            reason="Order must contain at least one item",
        )

    # Reserve each item
    reservations: list[dict[str, Any]] = []
    reserved_at = datetime.now(UTC).isoformat()

    for item in items:
        product_id = item.get("product_id", "unknown")
        quantity = item.get("quantity", 0)

        try:
            qty = int(quantity)
        except (TypeError, ValueError):
            raise InventoryReservationError(
                order_id=order_id,
                reason=f"Invalid quantity for product {product_id}: {quantity}",
                failed_items=[product_id],
            )

        if qty <= 0:
            raise InventoryReservationError(
                order_id=order_id,
                reason=f"Quantity must be positive for product {product_id}",
                failed_items=[product_id],
            )

        reservation_id = f"RES-{uuid.uuid4().hex[:8].upper()}"
        reservations.append(
            {
                "reservation_id": reservation_id,
                "product_id": product_id,
                "quantity": qty,
                "status": "reserved",
                "reserved_at": reserved_at,
            }
        )

    return {
        "order_id": order_id,
        "reservations": reservations,
        "total_items_reserved": len(reservations),
        "reserved_at": reserved_at,
    }


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Lambda handler for the ReserveInventory Step Functions task.

    Reserves inventory for order items as part of the parallel processing
    state (runs concurrently with payment capture).

    Args:
        event: Step Functions state input with order data.
        context: Lambda context object.

    Returns:
        Dict with inventory reservation result for the next state.

    Raises:
        InventoryReservationError: If reservation fails (caught by Step
            Functions catch block for routing to error handler).
    """
    eventbridge_client = boto3.client("events")

    order = event.get("order", event)
    order_id = order.get("order_id", "unknown")
    items = order.get("items", [])

    logger.info(
        "Reserving inventory",
        extra={"order_id": order_id, "item_count": len(items)},
    )

    try:
        reservation_result = reserve_inventory(order)

        # Publish success event
        _publish_event(
            client=eventbridge_client,
            detail_type="order.inventory.reserved",
            detail={
                "order_id": order_id,
                "total_items_reserved": reservation_result["total_items_reserved"],
                "reservation_ids": [
                    r["reservation_id"] for r in reservation_result["reservations"]
                ],
                "timestamp": reservation_result["reserved_at"],
            },
        )

        logger.info(
            "Inventory reserved successfully",
            extra={
                "order_id": order_id,
                "total_items_reserved": reservation_result["total_items_reserved"],
            },
        )

        # Return enriched state for the next step
        return {
            "order": order,
            "inventory": reservation_result,
        }

    except InventoryReservationError:
        # Publish failure event before re-raising
        _publish_event(
            client=eventbridge_client,
            detail_type="order.inventory.reservation_failed",
            detail={
                "order_id": order_id,
                "error": str(InventoryReservationError),
                "timestamp": datetime.now(UTC).isoformat(),
            },
        )
        raise
    except Exception as e:
        logger.error(
            "Unexpected error during inventory reservation",
            extra={"order_id": order_id, "error": str(e)},
            exc_info=True,
        )
        _publish_event(
            client=eventbridge_client,
            detail_type="order.inventory.reservation_failed",
            detail={
                "order_id": order_id,
                "error": str(e),
                "error_type": "UnexpectedError",
                "timestamp": datetime.now(UTC).isoformat(),
            },
        )
        raise InventoryReservationError(
            order_id=order_id,
            reason=f"Unexpected error: {str(e)}",
        )
