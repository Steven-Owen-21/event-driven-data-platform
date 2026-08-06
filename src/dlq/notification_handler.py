"""DLQ alarm notification handler.

Lambda function triggered by CloudWatch Alarm via SNS when messages appear
in a Dead Letter Queue. It extracts the DLQ queue name from the alarm,
queries the DLQ for message count and a sample message ID, then publishes
a formatted alert to the platform alerts SNS topic.
"""

from __future__ import annotations

import json
import os
from typing import Any

import boto3
import structlog

logger = structlog.get_logger(__name__)


def _get_sqs_client() -> Any:
    """Create SQS client, supporting LocalStack endpoint override."""
    endpoint_url = os.environ.get("AWS_ENDPOINT_URL")
    if endpoint_url:
        return boto3.client("sqs", endpoint_url=endpoint_url)
    return boto3.client("sqs")


def _get_sns_client() -> Any:
    """Create SNS client, supporting LocalStack endpoint override."""
    endpoint_url = os.environ.get("AWS_ENDPOINT_URL")
    if endpoint_url:
        return boto3.client("sns", endpoint_url=endpoint_url)
    return boto3.client("sns")


def extract_queue_name_from_alarm(alarm_message: dict[str, Any]) -> str | None:
    """Extract the DLQ queue name from the CloudWatch alarm message.

    The alarm dimensions contain the QueueName for the DLQ.
    """
    trigger = alarm_message.get("Trigger", {})
    dimensions = trigger.get("Dimensions", [])

    for dimension in dimensions:
        if dimension.get("name") == "QueueName" or dimension.get("Name") == "QueueName":
            return dimension.get("value") or dimension.get("Value")

    # Fallback: try to extract from alarm name
    alarm_name = alarm_message.get("AlarmName", "")
    if "-dlq-" in alarm_name:
        return alarm_name

    return None


def get_queue_url_from_name(sqs_client: Any, queue_name: str) -> str | None:
    """Resolve an SQS queue URL from its name."""
    try:
        response = sqs_client.get_queue_url(QueueName=queue_name)
        return response["QueueUrl"]
    except sqs_client.exceptions.QueueDoesNotExist:
        logger.warning("queue_not_found", queue_name=queue_name)
        return None
    except Exception as exc:
        logger.error("get_queue_url_failed", queue_name=queue_name, error=str(exc))
        return None


def get_dlq_details(sqs_client: Any, queue_url: str) -> dict[str, Any]:
    """Query the DLQ for approximate message count and sample a message ID.

    Returns a dict with message_count and sample_message_id (if available).
    """
    result: dict[str, Any] = {"message_count": 0, "sample_message_id": None}

    try:
        attrs_response = sqs_client.get_queue_attributes(
            QueueUrl=queue_url,
            AttributeNames=["ApproximateNumberOfMessages"],
        )
        result["message_count"] = int(
            attrs_response.get("Attributes", {}).get("ApproximateNumberOfMessages", "0")
        )
    except Exception as exc:
        logger.error("get_queue_attributes_failed", queue_url=queue_url, error=str(exc))

    # Peek at a message to get a sample message ID (without consuming it)
    try:
        receive_response = sqs_client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=1,
            VisibilityTimeout=0,  # Don't hide the message from other consumers
            WaitTimeSeconds=0,
        )
        messages = receive_response.get("Messages", [])
        if messages:
            result["sample_message_id"] = messages[0].get("MessageId")
    except Exception as exc:
        logger.warning("receive_message_failed", queue_url=queue_url, error=str(exc))

    return result


def format_alert_message(
    queue_name: str,
    message_count: int,
    sample_message_id: str | None,
    alarm_state: str,
    alarm_reason: str,
) -> dict[str, Any]:
    """Format a structured alert message for the SNS notification."""
    return {
        "alert_type": "DLQ_ALARM",
        "queue_name": queue_name,
        "message_count": message_count,
        "sample_message_id": sample_message_id or "N/A",
        "alarm_state": alarm_state,
        "alarm_reason": alarm_reason,
        "action_required": (
            f"Messages are accumulating in DLQ '{queue_name}'. "
            f"Investigate failed messages and use the DLQ reprocessor to retry."
        ),
    }


def publish_alert(
    sns_client: Any,
    topic_arn: str,
    queue_name: str,
    alert: dict[str, Any],
) -> str | None:
    """Publish a formatted DLQ alert to the platform alerts SNS topic.

    Returns the MessageId on success, None on failure.
    """
    subject = f"DLQ Alert: {queue_name} - {alert['message_count']} message(s)"
    # SNS subject is limited to 100 characters
    if len(subject) > 100:
        subject = subject[:97] + "..."

    message_body = json.dumps(alert, indent=2)

    try:
        response = sns_client.publish(
            TopicArn=topic_arn,
            Subject=subject,
            Message=message_body,
            MessageAttributes={
                "alert_type": {
                    "DataType": "String",
                    "StringValue": "DLQ_ALARM",
                },
                "queue_name": {
                    "DataType": "String",
                    "StringValue": queue_name,
                },
            },
        )
        return response.get("MessageId")
    except Exception as exc:
        logger.error(
            "publish_alert_failed",
            topic_arn=topic_arn,
            queue_name=queue_name,
            error=str(exc),
        )
        return None


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Lambda handler triggered by CloudWatch Alarm via SNS.

    Parses the alarm notification, extracts the DLQ queue name, queries
    the DLQ for message details, and sends a formatted alert to the
    platform alerts SNS topic.

    Environment Variables:
        PLATFORM_ALERTS_TOPIC_ARN: ARN of the SNS topic for platform alerts
        AWS_ENDPOINT_URL: Optional LocalStack endpoint URL
    """
    alerts_topic_arn = os.environ.get("PLATFORM_ALERTS_TOPIC_ARN", "")

    log = logger.bind(
        function_name=getattr(context, "function_name", "dlq-notification-handler"),
        request_id=getattr(context, "aws_request_id", "local"),
    )
    log.info("dlq_notification_handler_invoked", record_count=len(event.get("Records", [])))

    results: list[dict[str, Any]] = []

    for record in event.get("Records", []):
        sns_message = record.get("Sns", {})
        raw_message = sns_message.get("Message", "{}")

        try:
            alarm_message = json.loads(raw_message)
        except json.JSONDecodeError as exc:
            log.error("invalid_alarm_message", raw_message=raw_message, error=str(exc))
            results.append({"status": "error", "reason": "invalid_json"})
            continue

        alarm_state = alarm_message.get("NewStateValue", "UNKNOWN")
        alarm_reason = alarm_message.get("NewStateReason", "")

        queue_name = extract_queue_name_from_alarm(alarm_message)
        if not queue_name:
            log.warning("queue_name_not_found", alarm_message=alarm_message)
            results.append({"status": "error", "reason": "queue_name_not_found"})
            continue

        log.info(
            "processing_dlq_alarm",
            queue_name=queue_name,
            alarm_state=alarm_state,
        )

        sqs_client = _get_sqs_client()
        queue_url = get_queue_url_from_name(sqs_client, queue_name)

        if queue_url:
            dlq_details = get_dlq_details(sqs_client, queue_url)
        else:
            dlq_details = {"message_count": 0, "sample_message_id": None}

        alert = format_alert_message(
            queue_name=queue_name,
            message_count=dlq_details["message_count"],
            sample_message_id=dlq_details["sample_message_id"],
            alarm_state=alarm_state,
            alarm_reason=alarm_reason,
        )

        log.info(
            "dlq_alert_formatted",
            queue_name=queue_name,
            message_count=dlq_details["message_count"],
            sample_message_id=dlq_details["sample_message_id"],
        )

        if alerts_topic_arn:
            sns_client = _get_sns_client()
            message_id = publish_alert(sns_client, alerts_topic_arn, queue_name, alert)
            if message_id:
                log.info("alert_published", message_id=message_id, topic_arn=alerts_topic_arn)
                results.append({"status": "success", "message_id": message_id})
            else:
                log.error("alert_publish_failed", queue_name=queue_name)
                results.append({"status": "error", "reason": "publish_failed"})
        else:
            log.warning("no_alerts_topic_configured")
            results.append({"status": "skipped", "reason": "no_topic_configured"})

    return {
        "statusCode": 200,
        "body": json.dumps({"results": results}),
    }
