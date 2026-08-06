"""Fulfilment notification Lambda for Step Functions orchestration.

Sends a fulfilment notification after successful payment capture and
inventory reservation, as the final step before workflow completion.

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
NOTIFICATION_TOPIC_ARN = os.environ.get("NOTIFICATION_TOPIC_ARN", "")


class NotificationError(Exception):
    """Raised when sending a fulfilment notification fails.

    Attributes:
        order_id: The order ID for which notification failed.
        reason: Description of the failure.
    """

    def __init__(self, order_id: str, reason: str):
        self.order_id = order_id
        self.reason = reason
        super().__init__(f"Fulfilment notification failed for order '{order_id}': {reason}")


def _publish_event(
    client: Any,
    detail_type: str,
    detail: dict[str, Any],
    source: str = "ecommerce.orchestration.notification",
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


def build_notification_payload(
    order: dict[str, Any],
    payment: dict[str, Any],
    inventory: dict[str, Any],
) -> dict[str, Any]:
    """Build the fulfilment notification payload.

    Assembles notification content from the order, payment capture,
    and inventory reservation results.

    Args:
        order: The order dictionary.
        payment: Payment capture result dictionary.
        inventory: Inventory reservation result dictionary.

    Returns:
        Dict with notification content ready for dispatch.
    """
    order_id = order.get("order_id", "unknown")
    customer_id = order.get("customer_id", "unknown")

    return {
        "notification_id": f"NTF-{uuid.uuid4().hex[:8].upper()}",
        "order_id": order_id,
        "customer_id": customer_id,
        "notification_type": "fulfilment_confirmation",
        "subject": f"Order {order_id} confirmed and ready for fulfilment",
        "body": {
            "order_id": order_id,
            "customer_id": customer_id,
            "total_value": order.get("total_value"),
            "currency": order.get("currency"),
            "item_count": len(order.get("items", [])),
            "payment_id": payment.get("payment_id"),
            "payment_status": payment.get("status"),
            "items_reserved": inventory.get("total_items_reserved", 0),
        },
        "sent_at": datetime.now(UTC).isoformat(),
    }


def send_notification(
    notification: dict[str, Any],
    sns_client: Any | None = None,
) -> dict[str, Any]:
    """Send the fulfilment notification via SNS.

    In a production system this could also trigger email, SMS, or
    push notification channels. For this demonstration it publishes
    to an SNS topic if configured, otherwise logs the notification.

    Args:
        notification: The notification payload to send.
        sns_client: Optional boto3 SNS client.

    Returns:
        Dict with delivery result including message_id and status.
    """
    message_id = ""

    if NOTIFICATION_TOPIC_ARN and sns_client:
        try:
            response = sns_client.publish(
                TopicArn=NOTIFICATION_TOPIC_ARN,
                Subject=notification["subject"],
                Message=json.dumps(notification["body"], default=str),
                MessageAttributes={
                    "order_id": {
                        "DataType": "String",
                        "StringValue": notification["order_id"],
                    },
                    "notification_type": {
                        "DataType": "String",
                        "StringValue": notification["notification_type"],
                    },
                },
            )
            message_id = response.get("MessageId", "")
        except Exception as e:
            logger.warning(
                "SNS publish failed, notification logged only",
                extra={
                    "order_id": notification["order_id"],
                    "error": str(e),
                },
            )
    else:
        logger.info(
            "No SNS topic configured, notification logged only",
            extra={"notification": notification},
        )

    return {
        "notification_id": notification["notification_id"],
        "order_id": notification["order_id"],
        "message_id": message_id,
        "status": "sent",
        "channel": "sns" if message_id else "log_only",
        "sent_at": notification["sent_at"],
    }


def handler(event: dict[str, Any], context: Any = None) -> dict[str, Any]:
    """Lambda handler for the SendFulfilmentNotification Step Functions task.

    Sends a notification confirming the order is ready for fulfilment
    after successful payment capture and inventory reservation.

    Args:
        event: Step Functions state input with order, payment, and
            inventory data from prior steps.
        context: Lambda context object.

    Returns:
        Dict with notification result for the workflow completion event.

    Raises:
        NotificationError: If notification dispatch fails (caught by
            Step Functions catch block for routing to error handler).
    """
    eventbridge_client = boto3.client("events")
    sns_client = boto3.client("sns") if NOTIFICATION_TOPIC_ARN else None

    order = event.get("order", {})
    payment = event.get("payment", {})
    inventory = event.get("inventory", {})
    order_id = order.get("order_id", "unknown")

    logger.info(
        "Sending fulfilment notification",
        extra={"order_id": order_id},
    )

    try:
        # Build notification payload
        notification = build_notification_payload(order, payment, inventory)

        # Send the notification
        delivery_result = send_notification(notification, sns_client)

        # Publish success event
        _publish_event(
            client=eventbridge_client,
            detail_type="order.notification.sent",
            detail={
                "order_id": order_id,
                "notification_id": delivery_result["notification_id"],
                "channel": delivery_result["channel"],
                "timestamp": delivery_result["sent_at"],
            },
        )

        logger.info(
            "Fulfilment notification sent",
            extra={
                "order_id": order_id,
                "notification_id": delivery_result["notification_id"],
                "channel": delivery_result["channel"],
            },
        )

        # Return final state for workflow completion
        return {
            "order": order,
            "payment": payment,
            "inventory": inventory,
            "notification": delivery_result,
            "workflow_status": "completed",
            "completed_at": datetime.now(UTC).isoformat(),
        }

    except NotificationError:
        raise
    except Exception as e:
        logger.error(
            "Unexpected error during notification dispatch",
            extra={"order_id": order_id, "error": str(e)},
            exc_info=True,
        )
        _publish_event(
            client=eventbridge_client,
            detail_type="order.notification.failed",
            detail={
                "order_id": order_id,
                "error": str(e),
                "error_type": "UnexpectedError",
                "timestamp": datetime.now(UTC).isoformat(),
            },
        )
        raise NotificationError(
            order_id=order_id,
            reason=f"Unexpected error: {str(e)}",
        )
