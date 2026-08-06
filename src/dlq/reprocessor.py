"""DLQ Reprocessor module for the event-driven data platform.

Reads failed messages from Dead Letter Queues and republishes them to
the original source queue for reprocessing. Handles errors gracefully
to avoid losing messages — a message is only deleted from the DLQ after
it has been successfully sent to the source queue.
"""

import logging
from dataclasses import dataclass, field
from typing import Any

import boto3

logger = logging.getLogger(__name__)


@dataclass
class ReprocessResult:
    """Result of a DLQ reprocessing operation.

    Attributes:
        total_received: Number of messages read from the DLQ.
        successful: Number of messages successfully republished and deleted.
        failed: Number of messages that could not be republished.
        failed_message_ids: Message IDs that failed reprocessing.
    """

    total_received: int = 0
    successful: int = 0
    failed: int = 0
    failed_message_ids: list[str] = field(default_factory=list)

    @property
    def all_succeeded(self) -> bool:
        """Whether all received messages were successfully reprocessed."""
        return self.failed == 0 and self.total_received > 0


class DLQReprocessor:
    """Reprocesses failed messages from Dead Letter Queues.

    Reads messages from a specified DLQ, republishes them to the original
    source queue, and deletes successfully reprocessed messages from the DLQ.
    Messages are only deleted after confirmed delivery to the source queue
    to prevent data loss.

    Args:
        sqs_client: A boto3 SQS client instance.
    """

    def __init__(self, sqs_client: Any | None = None):
        self._sqs = sqs_client or boto3.client("sqs")

    def reprocess(
        self,
        dlq_url: str,
        source_queue_url: str,
        max_messages: int = 10,
    ) -> ReprocessResult:
        """Read messages from a DLQ and republish to the source queue.

        Messages are processed individually. Each message is sent to the
        source queue and only deleted from the DLQ upon successful send.
        If sending fails, the message remains in the DLQ for manual
        investigation.

        Args:
            dlq_url: The URL of the Dead Letter Queue to read from.
            source_queue_url: The URL of the original source queue to
                republish messages to.
            max_messages: Maximum number of messages to receive per call
                (1-10, default 10).

        Returns:
            ReprocessResult with counts of successful and failed messages.
        """
        max_messages = min(max(max_messages, 1), 10)
        result = ReprocessResult()

        logger.info(
            "Starting DLQ reprocessing",
            extra={
                "dlq_url": dlq_url,
                "source_queue_url": source_queue_url,
                "max_messages": max_messages,
            },
        )

        # Receive messages from DLQ
        try:
            response = self._sqs.receive_message(
                QueueUrl=dlq_url,
                MaxNumberOfMessages=max_messages,
                WaitTimeSeconds=5,
                MessageAttributeNames=["All"],
                AttributeNames=["All"],
            )
        except Exception as e:
            logger.error(
                "Failed to receive messages from DLQ",
                extra={
                    "dlq_url": dlq_url,
                    "error": str(e),
                },
            )
            return result

        messages = response.get("Messages", [])
        result.total_received = len(messages)

        if not messages:
            logger.info(
                "No messages found in DLQ",
                extra={"dlq_url": dlq_url},
            )
            return result

        logger.info(
            "Received messages from DLQ",
            extra={
                "dlq_url": dlq_url,
                "message_count": len(messages),
            },
        )

        # Process each message individually
        for message in messages:
            message_id = message.get("MessageId", "unknown")
            receipt_handle = message.get("ReceiptHandle", "")

            success = self._reprocess_message(
                message=message,
                source_queue_url=source_queue_url,
                dlq_url=dlq_url,
                receipt_handle=receipt_handle,
                message_id=message_id,
            )

            if success:
                result.successful += 1
            else:
                result.failed += 1
                result.failed_message_ids.append(message_id)

        logger.info(
            "DLQ reprocessing completed",
            extra={
                "dlq_url": dlq_url,
                "source_queue_url": source_queue_url,
                "total_received": result.total_received,
                "successful": result.successful,
                "failed": result.failed,
                "failed_message_ids": result.failed_message_ids,
            },
        )

        return result

    def _reprocess_message(
        self,
        message: dict[str, Any],
        source_queue_url: str,
        dlq_url: str,
        receipt_handle: str,
        message_id: str,
    ) -> bool:
        """Republish a single message to the source queue and delete from DLQ.

        Args:
            message: The SQS message dict from receive_message.
            source_queue_url: URL of the target source queue.
            dlq_url: URL of the DLQ (for deletion).
            receipt_handle: Receipt handle for deleting the message.
            message_id: The SQS message ID for logging.

        Returns:
            True if the message was successfully sent and deleted, False otherwise.
        """
        body = message.get("Body", "")

        # Build send parameters preserving message attributes
        send_params: dict[str, Any] = {
            "QueueUrl": source_queue_url,
            "MessageBody": body,
        }

        # Preserve message attributes if present
        message_attributes = message.get("MessageAttributes")
        if message_attributes:
            send_params["MessageAttributes"] = message_attributes

        # Step 1: Send to source queue
        try:
            send_response = self._sqs.send_message(**send_params)
            new_message_id = send_response.get("MessageId", "unknown")

            logger.info(
                "Message republished to source queue",
                extra={
                    "original_message_id": message_id,
                    "new_message_id": new_message_id,
                    "source_queue_url": source_queue_url,
                },
            )
        except Exception as e:
            logger.error(
                "Failed to republish message to source queue",
                extra={
                    "message_id": message_id,
                    "source_queue_url": source_queue_url,
                    "error": str(e),
                },
            )
            # Do NOT delete from DLQ — message must not be lost
            return False

        # Step 2: Delete from DLQ only after successful send
        try:
            self._sqs.delete_message(
                QueueUrl=dlq_url,
                ReceiptHandle=receipt_handle,
            )

            logger.info(
                "Message deleted from DLQ",
                extra={
                    "message_id": message_id,
                    "dlq_url": dlq_url,
                },
            )
        except Exception as e:
            # Message was sent but not deleted from DLQ.
            # This may result in a duplicate but will not lose the message.
            logger.warning(
                "Message sent to source queue but failed to delete from DLQ. "
                "May result in duplicate processing on next reprocess run.",
                extra={
                    "message_id": message_id,
                    "dlq_url": dlq_url,
                    "error": str(e),
                },
            )
            # Still count as success since the message reached the source queue
            return True

        return True


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Lambda handler for DLQ reprocessing.

    Can be invoked manually or via CloudWatch Events/EventBridge schedule.
    Expects the event to contain `dlq_url` and `source_queue_url` fields,
    or processes SQS event records if triggered as an SQS Lambda consumer.

    Args:
        event: Lambda event containing queue configuration or SQS records.
        context: Lambda context object.

    Returns:
        Dict with reprocessing results.
    """
    logger.info(
        "DLQ reprocessor Lambda invoked",
        extra={"event_keys": list(event.keys())},
    )

    reprocessor = DLQReprocessor()

    # Case 1: Manual invocation with explicit queue URLs
    if "dlq_url" in event and "source_queue_url" in event:
        dlq_url = event["dlq_url"]
        source_queue_url = event["source_queue_url"]
        max_messages = event.get("max_messages", 10)

        result = reprocessor.reprocess(
            dlq_url=dlq_url,
            source_queue_url=source_queue_url,
            max_messages=max_messages,
        )

        return {
            "statusCode": 200,
            "body": {
                "total_received": result.total_received,
                "successful": result.successful,
                "failed": result.failed,
                "failed_message_ids": result.failed_message_ids,
                "all_succeeded": result.all_succeeded,
            },
        }

    # Case 2: SQS event source (DLQ is the event source, forward to source queue)
    if "Records" in event:
        source_queue_url = event.get("source_queue_url", "")
        if not source_queue_url:
            logger.error(
                "SQS event received but no source_queue_url configured. "
                "Set source_queue_url in the Lambda environment or event."
            )
            return {
                "statusCode": 400,
                "body": {"error": "source_queue_url is required for SQS event processing"},
            }

        records = event["Records"]
        successful = 0
        failed = 0
        failed_ids: list[str] = []

        for record in records:
            message_id = record.get("messageId", "unknown")
            body = record.get("body", "")

            send_params: dict[str, Any] = {
                "QueueUrl": source_queue_url,
                "MessageBody": body,
            }

            # Preserve message attributes from SQS record
            msg_attrs = record.get("messageAttributes")
            if msg_attrs:
                # Convert from SQS record format to send_message format
                converted_attrs: dict[str, Any] = {}
                for attr_name, attr_value in msg_attrs.items():
                    converted_attrs[attr_name] = {
                        "DataType": attr_value.get("dataType", "String"),
                        "StringValue": attr_value.get("stringValue", ""),
                    }
                send_params["MessageAttributes"] = converted_attrs

            try:
                reprocessor._sqs.send_message(**send_params)
                successful += 1
                logger.info(
                    "SQS record republished to source queue",
                    extra={
                        "message_id": message_id,
                        "source_queue_url": source_queue_url,
                    },
                )
            except Exception as e:
                failed += 1
                failed_ids.append(message_id)
                logger.error(
                    "Failed to republish SQS record",
                    extra={
                        "message_id": message_id,
                        "source_queue_url": source_queue_url,
                        "error": str(e),
                    },
                )

        return {
            "statusCode": 200,
            "body": {
                "total_received": len(records),
                "successful": successful,
                "failed": failed,
                "failed_message_ids": failed_ids,
                "all_succeeded": failed == 0,
            },
        }

    logger.error(
        "Invalid event format: expected 'dlq_url'+'source_queue_url' or 'Records'",
        extra={"event_keys": list(event.keys())},
    )
    return {
        "statusCode": 400,
        "body": {"error": "Invalid event format"},
    }
