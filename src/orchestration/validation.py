"""Order validation Lambda for Step Functions orchestration.

Validates an order's structure and business rules as the first
step in the order-processing-workflow.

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

# Valid values for business rule validation
VALID_CUSTOMER_TIERS = {"bronze", "silver", "gold", "platinum"}
VALID_CURRENCIES = {"GBP", "EUR", "USD"}
REQUIRED_ORDER_FIELDS = {
    "order_id",
    "customer_id",
    "customer_tier",
    "items",
    "total_value",
    "currency",
    "timestamp",
}
REQUIRED_ITEM_FIELDS = {
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
}


class OrderValidationError(Exception):
    """Raised when an order fails validation checks.

    Attributes:
        order_id: The order ID that failed validation (if available).
        errors: List of validation error messages.
    """

    def __init__(self, order_id: str, errors: list[str]):
        self.order_id = order_id
        self.errors = errors
        super().__init__(f"Order validation failed for '{order_id}': {'; '.join(errors)}")


def _publish_event(
    client: Any,
    detail_type: str,
    detail: dict[str, Any],
    source: str = "ecommerce.orchestration.validation",
) -> None:
    """Publish an observability event to EventBridge.

    Args:
        client: boto3 EventBridge client.
        detail_type: Event detail type (e.g. "order.validation.succeeded").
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


def validate_order(order: dict[str, Any]) -> list[str]:
    """Validate order structure and business rules.

    Checks:
    - All required fields are present
    - customer_tier is a valid tier
    - currency is a supported currency
    - total_value is positive
    - items list is non-empty
    - Each item has required fields with valid types

    Args:
        order: The order payload dictionary.

    Returns:
        List of validation error messages (empty if valid).
    """
    errors: list[str] = []

    # Check required top-level fields
    missing_fields = REQUIRED_ORDER_FIELDS - set(order.keys())
    if missing_fields:
        errors.append(f"Missing required fields: {sorted(missing_fields)}")

    # Validate customer_tier
    customer_tier = order.get("customer_tier")
    if customer_tier and customer_tier not in VALID_CUSTOMER_TIERS:
        errors.append(
            f"Invalid customer_tier '{customer_tier}'. "
            f"Must be one of: {sorted(VALID_CUSTOMER_TIERS)}"
        )

    # Validate currency
    currency = order.get("currency")
    if currency and currency not in VALID_CURRENCIES:
        errors.append(f"Invalid currency '{currency}'. Must be one of: {sorted(VALID_CURRENCIES)}")

    # Validate total_value
    total_value = order.get("total_value")
    if total_value is not None:
        try:
            if float(total_value) <= 0:
                errors.append("total_value must be greater than zero")
        except (TypeError, ValueError):
            errors.append(f"total_value must be a number, got: {type(total_value).__name__}")

    # Validate items
    items = order.get("items")
    if items is not None:
        if not isinstance(items, list):
            errors.append("items must be a list")
        elif len(items) == 0:
            errors.append("items must contain at least one item")
        else:
            for idx, item in enumerate(items):
                if not isinstance(item, dict):
                    errors.append(f"items[{idx}] must be a dictionary")
                    continue
                missing_item_fields = REQUIRED_ITEM_FIELDS - set(item.keys())
                if missing_item_fields:
                    errors.append(f"items[{idx}] missing fields: {sorted(missing_item_fields)}")
                # Validate quantity is positive integer
                quantity = item.get("quantity")
                if quantity is not None:
                    try:
                        if int(quantity) <= 0:
                            errors.append(f"items[{idx}].quantity must be positive")
                    except (TypeError, ValueError):
                        errors.append(f"items[{idx}].quantity must be an integer")
                # Validate unit_price is positive
                unit_price = item.get("unit_price")
                if unit_price is not None:
                    try:
                        if float(unit_price) <= 0:
                            errors.append(f"items[{idx}].unit_price must be positive")
                    except (TypeError, ValueError):
                        errors.append(f"items[{idx}].unit_price must be a number")

    return errors


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Lambda handler for the ValidateOrder Step Functions task.

    Validates the order payload from the Step Functions state input.
    On success, returns the validated order with a validation timestamp.
    On failure, raises an error with details for the catch block.

    Args:
        event: Step Functions state input containing the order data.
        context: Lambda context object.

    Returns:
        Dict with validated order and validation metadata for the next state.

    Raises:
        OrderValidationError: If the order fails validation (caught by
            Step Functions catch block for routing to error handler).
    """
    eventbridge_client = boto3.client("events")

    order = event.get("order", event)
    order_id = order.get("order_id", "unknown")

    logger.info(
        "Validating order",
        extra={"order_id": order_id},
    )

    try:
        errors = validate_order(order)

        if errors:
            # Publish failure event for observability
            _publish_event(
                client=eventbridge_client,
                detail_type="order.validation.failed",
                detail={
                    "order_id": order_id,
                    "errors": errors,
                    "timestamp": datetime.now(UTC).isoformat(),
                },
            )

            raise OrderValidationError(order_id=order_id, errors=errors)

        # Publish success event for observability
        validation_timestamp = datetime.now(UTC).isoformat()
        _publish_event(
            client=eventbridge_client,
            detail_type="order.validation.succeeded",
            detail={
                "order_id": order_id,
                "timestamp": validation_timestamp,
            },
        )

        logger.info(
            "Order validation succeeded",
            extra={"order_id": order_id},
        )

        # Return enriched state for the next step
        return {
            "order": order,
            "validation": {
                "status": "valid",
                "validated_at": validation_timestamp,
            },
        }

    except OrderValidationError:
        raise
    except Exception as e:
        # Unexpected errors — publish failure and re-raise for retry
        logger.error(
            "Unexpected error during order validation",
            extra={"order_id": order_id, "error": str(e)},
            exc_info=True,
        )
        _publish_event(
            client=eventbridge_client,
            detail_type="order.validation.failed",
            detail={
                "order_id": order_id,
                "error": str(e),
                "error_type": "UnexpectedError",
                "timestamp": datetime.now(UTC).isoformat(),
            },
        )
        raise
