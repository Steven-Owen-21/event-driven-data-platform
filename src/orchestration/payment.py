"""Payment capture Lambda for Step Functions orchestration.

Captures payment for a validated and enriched order as part of
the parallel processing state in the order-processing-workflow.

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


class PaymentCaptureError(Exception):
    """Raised when payment capture fails.

    Attributes:
        order_id: The order ID for which payment capture failed.
        reason: Description of the failure.
    """

    def __init__(self, order_id: str, reason: str):
        self.order_id = order_id
        self.reason = reason
        super().__init__(f"Payment capture failed for order '{order_id}': {reason}")


def _publish_event(
    client: Any,
    detail_type: str,
    detail: dict[str, Any],
    source: str = "ecommerce.orchestration.payment",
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


def capture_payment(order: dict[str, Any]) -> dict[str, Any]:
    """Simulate payment capture for an order.

    In a production system this would call a payment gateway (Stripe,
    Adyen, etc.). For this portfolio demonstration, it simulates
    a successful payment capture with a generated payment ID.

    Args:
        order: The order dictionary containing total_value and currency.

    Returns:
        Dict with payment capture result including payment_id and status.

    Raises:
        PaymentCaptureError: If required payment fields are missing.
    """
    order_id = order.get("order_id", "unknown")
    total_value = order.get("total_value")
    currency = order.get("currency")

    if total_value is None:
        raise PaymentCaptureError(
            order_id=order_id,
            reason="Missing total_value in order",
        )

    if currency is None:
        raise PaymentCaptureError(
            order_id=order_id,
            reason="Missing currency in order",
        )

    try:
        amount = float(total_value)
    except (TypeError, ValueError):
        raise PaymentCaptureError(
            order_id=order_id,
            reason=f"Invalid total_value: {total_value}",
        )

    if amount <= 0:
        raise PaymentCaptureError(
            order_id=order_id,
            reason=f"Payment amount must be positive, got: {amount}",
        )

    # Generate payment capture result
    payment_id = f"PAY-{uuid.uuid4().hex[:8].upper()}"

    return {
        "payment_id": payment_id,
        "order_id": order_id,
        "amount": amount,
        "currency": currency,
        "status": "captured",
        "payment_method": order.get("payment_method", "card"),
        "captured_at": datetime.now(UTC).isoformat(),
    }


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Lambda handler for the CapturePayment Step Functions task.

    Captures payment for the order as part of the parallel processing
    state (runs concurrently with inventory reservation).

    Args:
        event: Step Functions state input with order data.
        context: Lambda context object.

    Returns:
        Dict with payment capture result for the next state.

    Raises:
        PaymentCaptureError: If payment capture fails (caught by Step
            Functions catch block for routing to error handler).
    """
    eventbridge_client = boto3.client("events")

    order = event.get("order", event)
    order_id = order.get("order_id", "unknown")

    logger.info(
        "Capturing payment",
        extra={"order_id": order_id, "total_value": order.get("total_value")},
    )

    try:
        payment_result = capture_payment(order)

        # Publish success event
        _publish_event(
            client=eventbridge_client,
            detail_type="order.payment.captured",
            detail={
                "order_id": order_id,
                "payment_id": payment_result["payment_id"],
                "amount": payment_result["amount"],
                "currency": payment_result["currency"],
                "timestamp": payment_result["captured_at"],
            },
        )

        logger.info(
            "Payment captured successfully",
            extra={
                "order_id": order_id,
                "payment_id": payment_result["payment_id"],
                "amount": payment_result["amount"],
            },
        )

        # Return enriched state for the next step
        return {
            "order": order,
            "payment": payment_result,
        }

    except PaymentCaptureError:
        # Publish failure event before re-raising
        _publish_event(
            client=eventbridge_client,
            detail_type="order.payment.failed",
            detail={
                "order_id": order_id,
                "error": str(PaymentCaptureError),
                "timestamp": datetime.now(UTC).isoformat(),
            },
        )
        raise
    except Exception as e:
        logger.error(
            "Unexpected error during payment capture",
            extra={"order_id": order_id, "error": str(e)},
            exc_info=True,
        )
        _publish_event(
            client=eventbridge_client,
            detail_type="order.payment.failed",
            detail={
                "order_id": order_id,
                "error": str(e),
                "error_type": "UnexpectedError",
                "timestamp": datetime.now(UTC).isoformat(),
            },
        )
        raise PaymentCaptureError(
            order_id=order_id,
            reason=f"Unexpected error: {str(e)}",
        )
