"""Inventory event consumer Lambda handler.

Processes inventory.updated events from the Inventory SQS queue,
writes raw events to S3 raw bucket partitioned by date and event type.

Requirements: 3.1, 3.2
"""

import json
import os
import uuid
from datetime import UTC, datetime
from typing import Any

import boto3

from src.consumers.base_consumer import BaseEventConsumer
from src.consumers.metrics_emitter import MetricsEmitter
from src.consumers.structured_logger import StructuredLogger

# Environment variables
RAW_BUCKET = os.environ.get("RAW_EVENTS_BUCKET", "ecommerce-raw-events")
SERVICE_NAME = "inventory-consumer"
METRICS_NAMESPACE = "EcommerceAnalytics/Consumers"


class InventoryConsumer(BaseEventConsumer):
    """Processes inventory.updated events from the Inventory SQS queue.

    Writes raw event payloads to S3 in the raw events bucket,
    partitioned by date and event type for downstream processing.

    Args:
        metrics_emitter: MetricsEmitter instance for CloudWatch metrics.
        logger: StructuredLogger instance for JSON logging.
        s3_client: Optional boto3 S3 client (created if not provided).
        raw_bucket: S3 bucket name for raw events storage.
    """

    def __init__(
        self,
        metrics_emitter: MetricsEmitter,
        logger: StructuredLogger,
        s3_client: Any | None = None,
        raw_bucket: str = RAW_BUCKET,
    ):
        super().__init__(metrics_emitter, logger)
        self._s3 = s3_client or boto3.client("s3")
        self._raw_bucket = raw_bucket

    def process_message(self, body: dict[str, Any], record: dict[str, Any]) -> dict[str, Any]:
        """Process an inventory.updated event message.

        Extracts inventory details from the message body and writes the
        raw event to S3 partitioned by date and event type.

        Args:
            body: The parsed JSON message body containing inventory event data.
            record: The full SQS record (includes messageId, attributes, etc.).

        Returns:
            Dict with S3 write metadata (bucket, key).

        Raises:
            KeyError: If required fields are missing from the event body.
            Exception: If S3 write fails.
        """
        event_type = self._extract_event_type(body)
        timestamp = self._extract_timestamp(body)
        product_id = body.get("product_id") or body.get("detail", {}).get("product_id", "")
        warehouse_id = body.get("warehouse_id") or body.get("detail", {}).get("warehouse_id", "")

        # Generate the S3 key partitioned by date and event type
        s3_key = self._generate_s3_key(timestamp, event_type, product_id)

        # Write the raw event to S3
        self._s3.put_object(
            Bucket=self._raw_bucket,
            Key=s3_key,
            Body=json.dumps(body, default=str),
            ContentType="application/json",
            Metadata={
                "event_type": event_type,
                "product_id": product_id,
                "warehouse_id": warehouse_id,
                "message_id": record.get("messageId", ""),
            },
        )

        self._logger.info(
            message=f"Raw event written to S3: s3://{self._raw_bucket}/{s3_key}",
            event_type=event_type,
            product_id=product_id,
            warehouse_id=warehouse_id,
            s3_bucket=self._raw_bucket,
            s3_key=s3_key,
        )

        return {"bucket": self._raw_bucket, "key": s3_key}

    def _extract_timestamp(self, body: dict[str, Any]) -> datetime:
        """Extract and parse the event timestamp.

        Args:
            body: The parsed message body.

        Returns:
            Parsed datetime, or current UTC time if not found/parseable.
        """
        timestamp_str = body.get("timestamp") or body.get("detail", {}).get("timestamp")
        if timestamp_str:
            try:
                return datetime.fromisoformat(str(timestamp_str))
            except (ValueError, TypeError):
                pass
        return datetime.now(UTC)

    def _generate_s3_key(self, timestamp: datetime, event_type: str, product_id: str) -> str:
        """Generate a partitioned S3 key for the raw event.

        Format: year=YYYY/month=MM/day=DD/event_type=TYPE/PRODUCT_ID-UUID.json

        Args:
            timestamp: Event timestamp for date partitioning.
            event_type: Domain event type for type partitioning.
            product_id: Product identifier for the filename.

        Returns:
            S3 key string with Hive-style partitioning.
        """
        year = timestamp.strftime("%Y")
        month = timestamp.strftime("%m")
        day = timestamp.strftime("%d")
        unique_id = uuid.uuid4().hex[:8]
        safe_event_type = event_type.replace(".", "_")

        filename = f"{product_id}-{unique_id}.json" if product_id else f"{unique_id}.json"

        return f"year={year}/month={month}/day={day}/" f"event_type={safe_event_type}/{filename}"


def handler(event: dict[str, Any], context: Any) -> dict[str, list[dict[str, str]]]:
    """Lambda handler entry point for the Inventory Consumer.

    Instantiates the InventoryConsumer and processes the SQS batch event.

    Args:
        event: SQS batch event containing Records.
        context: Lambda context object.

    Returns:
        BatchItemFailures response for partial batch failure reporting.
    """
    logger = StructuredLogger(service_name=SERVICE_NAME)
    metrics = MetricsEmitter(namespace=METRICS_NAMESPACE, service_name=SERVICE_NAME)

    if hasattr(context, "aws_request_id"):
        logger.request_id = context.aws_request_id

    consumer = InventoryConsumer(metrics_emitter=metrics, logger=logger)
    return consumer.handle_batch(event)
