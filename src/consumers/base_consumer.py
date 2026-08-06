"""Base event consumer with partial batch failure reporting.

Provides an abstract base class for SQS Lambda consumers that:
- Processes each message in a batch independently
- Isolates individual message failures without affecting others
- Reports failed messages via the BatchItemFailures response pattern
- Emits structured JSON logs and CloudWatch metrics per message

Concrete consumers extend BaseEventConsumer and implement process_message().
"""

import json
import time
import traceback
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

from src.consumers.metrics_emitter import MetricsEmitter
from src.consumers.structured_logger import StructuredLogger


@dataclass
class ProcessingResult:
    """Result of processing a single SQS message.

    Attributes:
        success: Whether the message was processed successfully.
        message_id: The SQS message ID.
        event_type: The domain event type that was processed.
        order_id: The order ID extracted from the message (if applicable).
        error: Error message if processing failed.
        duration_ms: Processing time in milliseconds.
    """

    success: bool
    message_id: str
    event_type: str = ""
    order_id: str = ""
    error: str = ""
    duration_ms: float = 0.0


@dataclass
class BatchItemFailures:
    """SQS partial batch failure response.

    This matches the Lambda response format for ReportBatchItemFailures,
    allowing SQS to retry only the failed messages rather than the entire batch.

    Attributes:
        batch_item_failures: List of failed message item identifiers.
    """

    batch_item_failures: list[dict[str, str]] = field(default_factory=list)

    def add_failure(self, message_id: str) -> None:
        """Add a failed message ID to the response.

        Args:
            message_id: The SQS message ID that failed processing.
        """
        self.batch_item_failures.append({"itemIdentifier": message_id})

    @property
    def failed_count(self) -> int:
        """Number of failed messages in this batch."""
        return len(self.batch_item_failures)

    def to_response(self) -> dict[str, list[dict[str, str]]]:
        """Convert to Lambda handler response format.

        Returns:
            Dict matching the SQS partial batch failure response schema:
            {"batchItemFailures": [{"itemIdentifier": "msg-id"}, ...]}
        """
        return {"batchItemFailures": self.batch_item_failures}


class BaseEventConsumer(ABC):
    """Abstract base class for SQS Lambda event consumers.

    Implements the partial batch failure pattern (ReportBatchItemFailures)
    where each message in an SQS batch is processed independently. Failures
    in one message do not affect processing of others.

    Subclasses must implement process_message() with their specific
    business logic.

    Args:
        metrics_emitter: MetricsEmitter instance for CloudWatch metrics.
        logger: StructuredLogger instance for JSON logging.
    """

    def __init__(self, metrics_emitter: MetricsEmitter, logger: StructuredLogger):
        self._metrics = metrics_emitter
        self._logger = logger

    def handle_batch(self, event: dict[str, Any]) -> dict[str, list[dict[str, str]]]:
        """Process an SQS batch event with individual message error isolation.

        Iterates over all records in the SQS event, processing each independently.
        Failed messages are collected into a BatchItemFailures response so SQS
        only retries those specific messages.

        Args:
            event: The SQS Lambda event containing a "Records" list. Each record
                has "messageId", "body", and optional "messageAttributes".

        Returns:
            A dict with "batchItemFailures" listing failed message IDs.
            Empty list means all messages processed successfully.
        """
        records = event.get("Records", [])
        failures = BatchItemFailures()

        # Extract request ID from Lambda context if available in the event
        request_id = event.get("requestContext", {}).get("requestId", "")
        if request_id:
            self._logger.request_id = request_id

        self._logger.info(
            message=f"Processing batch of {len(records)} messages",
            event_type="batch",
            batch_size=len(records),
        )

        for record in records:
            message_id = record.get("messageId", "")
            result = self._process_single_message(record)

            if not result.success:
                failures.add_failure(message_id)

        # Flush all buffered metrics at the end of batch processing
        self._metrics.flush()

        self._logger.info(
            message=f"Batch complete: {len(records) - failures.failed_count} succeeded, {failures.failed_count} failed",
            event_type="batch",
            batch_size=len(records),
            success_count=len(records) - failures.failed_count,
            failure_count=failures.failed_count,
        )

        return failures.to_response()

    def _process_single_message(self, record: dict[str, Any]) -> ProcessingResult:
        """Process a single SQS message with error isolation.

        Wraps the abstract process_message() call with timing, logging,
        and metrics emission. Exceptions are caught to prevent one failed
        message from affecting the rest of the batch.

        Args:
            record: A single SQS record from the batch event.

        Returns:
            ProcessingResult indicating success or failure.
        """
        message_id = record.get("messageId", "")
        body_str = record.get("body", "{}")

        # Parse the message body
        try:
            body = json.loads(body_str)
        except (json.JSONDecodeError, TypeError) as exc:
            self._logger.error(
                message=f"Failed to parse message body: {exc}",
                event_type="unknown",
                order_id="",
                message_id=message_id,
                error_type="JSONDecodeError",
            )
            self._metrics.record_message_failed("unknown")
            return ProcessingResult(
                success=False,
                message_id=message_id,
                event_type="unknown",
                error=f"JSON parse error: {exc}",
            )

        # Extract event metadata from the body
        event_type = self._extract_event_type(body)
        order_id = self._extract_order_id(body)

        # Process with timing
        start_time = time.perf_counter()
        try:
            self.process_message(body, record)
            duration_ms = (time.perf_counter() - start_time) * 1000

            # Record success metrics
            self._metrics.record_message_processed(event_type)
            self._metrics.record_processing_duration(event_type, duration_ms)

            self._logger.info(
                message="Message processed successfully",
                event_type=event_type,
                order_id=order_id,
                processing_duration_ms=round(duration_ms, 2),
                message_id=message_id,
            )

            return ProcessingResult(
                success=True,
                message_id=message_id,
                event_type=event_type,
                order_id=order_id,
                duration_ms=round(duration_ms, 2),
            )

        except Exception as exc:
            duration_ms = (time.perf_counter() - start_time) * 1000

            # Record failure metrics
            self._metrics.record_message_failed(event_type)
            self._metrics.record_processing_duration(event_type, duration_ms)

            # Log error with full context for debugging
            self._logger.error(
                message=f"Message processing failed: {type(exc).__name__}: {exc}",
                event_type=event_type,
                order_id=order_id,
                processing_duration_ms=round(duration_ms, 2),
                message_id=message_id,
                error_type=type(exc).__name__,
                error_message=str(exc),
                stacktrace=traceback.format_exc(),
            )

            return ProcessingResult(
                success=False,
                message_id=message_id,
                event_type=event_type,
                order_id=order_id,
                error=f"{type(exc).__name__}: {exc}",
                duration_ms=round(duration_ms, 2),
            )

    @abstractmethod
    def process_message(self, body: dict[str, Any], record: dict[str, Any]) -> Any:
        """Process a single deserialized message.

        Subclasses implement this method with their specific business logic.
        Exceptions raised here will be caught by the batch handler and the
        message will be reported as a batch item failure.

        Args:
            body: The parsed JSON message body.
            record: The full SQS record (includes messageId, attributes, etc.).

        Returns:
            Implementation-specific result (ignored by base class).

        Raises:
            Any exception to indicate processing failure.
        """
        ...

    def _extract_event_type(self, body: dict[str, Any]) -> str:
        """Extract the event type from a message body.

        Checks common locations for the event type:
        - body["detail-type"] (EventBridge envelope)
        - body["event_type"]
        - body["detail"]["event_type"]

        Args:
            body: The parsed message body.

        Returns:
            The event type string, or "unknown" if not found.
        """
        # EventBridge wrapped in SQS puts detail-type at top level
        if "detail-type" in body:
            return body["detail-type"]
        if "event_type" in body:
            return body["event_type"]
        if isinstance(body.get("detail"), dict):
            return body["detail"].get("event_type", "unknown")
        return "unknown"

    def _extract_order_id(self, body: dict[str, Any]) -> str:
        """Extract the order ID from a message body.

        Checks common locations for the order ID:
        - body["order_id"]
        - body["detail"]["order_id"]

        Args:
            body: The parsed message body.

        Returns:
            The order ID string, or empty string if not found.
        """
        if "order_id" in body:
            return body["order_id"]
        if isinstance(body.get("detail"), dict):
            return body["detail"].get("order_id", "")
        return ""
