"""Event Publisher module for the event-driven data platform.

Validates domain events against JSON Schema and publishes them to
the EventBridge custom event bus. Supports single and batch publishing
with structured error handling for validation failures.
"""

import json
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import boto3

from src.schemas.validator import SchemaNotFoundError, SchemaValidator, ValidationResult

logger = logging.getLogger(__name__)


class EventValidationError(Exception):
    """Raised when an event fails schema validation before publishing.

    Attributes:
        event_type: The event type that failed validation.
        payload: The full event payload that was rejected.
        errors: List of validation error messages.
    """

    def __init__(self, event_type: str, payload: dict, errors: list[str]):
        self.event_type = event_type
        self.payload = payload
        self.errors = errors
        super().__init__(f"Event validation failed for '{event_type}': {'; '.join(errors)}")


@dataclass
class PublishResult:
    """Result of publishing a single event to EventBridge.

    Attributes:
        event_id: The EventBridge-assigned event ID.
        event_type: The event type that was published.
        success: Whether the publish succeeded.
    """

    event_id: str
    event_type: str
    success: bool


@dataclass
class BatchPublishResult:
    """Result of publishing a batch of events to EventBridge.

    Attributes:
        successful: List of successfully published results.
        failed: List of failed entries with error details.
        total: Total number of events in the batch.
    """

    successful: list[PublishResult] = field(default_factory=list)
    failed: list[dict[str, Any]] = field(default_factory=list)
    total: int = 0

    @property
    def success_count(self) -> int:
        """Number of successfully published events."""
        return len(self.successful)

    @property
    def failure_count(self) -> int:
        """Number of failed events."""
        return len(self.failed)


# Map event types to EventBridge source identifiers
_EVENT_TYPE_TO_SOURCE: dict[str, str] = {
    "order.placed": "ecommerce.orders",
    "order.shipped": "ecommerce.shipments",
    "payment.processed": "ecommerce.payments",
    "inventory.updated": "ecommerce.inventory",
}


class EventPublisher:
    """Publishes validated domain events to EventBridge.

    Validates all events against their JSON Schema before publishing.
    Supports single event publishing and batch publishing (up to 10 events
    per EventBridge PutEvents call).

    Args:
        event_bus_name: Name of the EventBridge custom event bus.
        schema_validator: SchemaValidator instance for event validation.
        eventbridge_client: Optional boto3 EventBridge client (created if not provided).
    """

    # EventBridge PutEvents limit
    MAX_BATCH_SIZE = 10

    def __init__(
        self,
        event_bus_name: str,
        schema_validator: SchemaValidator,
        eventbridge_client: Any | None = None,
    ):
        self._event_bus_name = event_bus_name
        self._schema_validator = schema_validator
        self._client = eventbridge_client or boto3.client("events")

    def publish_event(self, event_type: str, detail: dict) -> PublishResult:
        """Validate an event against its schema and publish to EventBridge.

        Args:
            event_type: The event type string (e.g. "order.placed").
            detail: The event payload dictionary.

        Returns:
            PublishResult with the assigned event_id on success.

        Raises:
            EventValidationError: If the event fails schema validation.
                The full payload and validation errors are logged.
            SchemaNotFoundError: If no schema exists for the event type.
        """
        # Validate against schema
        validation_result = self._validate_event(event_type, detail)

        if not validation_result.is_valid:
            logger.error(
                "Event validation failed",
                extra={
                    "event_type": event_type,
                    "payload": json.dumps(detail, default=str),
                    "validation_errors": validation_result.errors,
                },
            )
            raise EventValidationError(
                event_type=event_type,
                payload=detail,
                errors=validation_result.errors,
            )

        # Build EventBridge entry
        source = _EVENT_TYPE_TO_SOURCE.get(event_type, f"ecommerce.{event_type}")
        entry = {
            "Source": source,
            "DetailType": event_type,
            "Detail": json.dumps(detail, default=str),
            "EventBusName": self._event_bus_name,
            "Time": datetime.now(UTC),
        }

        # Publish to EventBridge
        response = self._client.put_events(Entries=[entry])

        # Check for failures in the response
        failed_count = response.get("FailedEntryCount", 0)
        if failed_count > 0:
            error_entry = response["Entries"][0]
            logger.error(
                "EventBridge publish failed",
                extra={
                    "event_type": event_type,
                    "error_code": error_entry.get("ErrorCode"),
                    "error_message": error_entry.get("ErrorMessage"),
                },
            )
            return PublishResult(
                event_id="",
                event_type=event_type,
                success=False,
            )

        event_id = response["Entries"][0].get("EventId", "")
        logger.info(
            "Event published successfully",
            extra={
                "event_type": event_type,
                "event_id": event_id,
                "event_bus": self._event_bus_name,
            },
        )

        return PublishResult(
            event_id=event_id,
            event_type=event_type,
            success=True,
        )

    def publish_batch(self, events: list[dict[str, Any]]) -> BatchPublishResult:
        """Publish multiple events with individual validation.

        Each event in the batch is validated independently. Valid events are
        published in chunks of up to 10 (EventBridge PutEvents limit).
        Invalid events are recorded in the failed list without stopping
        the batch.

        Args:
            events: List of dicts, each with "event_type" (str) and "detail" (dict).

        Returns:
            BatchPublishResult with successful and failed entries.
        """
        result = BatchPublishResult(total=len(events))

        # Separate valid and invalid events
        valid_entries: list[tuple[int, str, dict]] = []  # (index, event_type, entry)

        for idx, event in enumerate(events):
            event_type = event.get("event_type", "")
            detail = event.get("detail", {})

            try:
                validation_result = self._validate_event(event_type, detail)
            except SchemaNotFoundError as e:
                logger.error(
                    "Schema not found during batch validation",
                    extra={
                        "event_type": event_type,
                        "batch_index": idx,
                        "error": str(e),
                    },
                )
                result.failed.append(
                    {
                        "index": idx,
                        "event_type": event_type,
                        "error": str(e),
                        "error_type": "SchemaNotFoundError",
                    }
                )
                continue

            if not validation_result.is_valid:
                logger.error(
                    "Batch event validation failed",
                    extra={
                        "event_type": event_type,
                        "batch_index": idx,
                        "payload": json.dumps(detail, default=str),
                        "validation_errors": validation_result.errors,
                    },
                )
                result.failed.append(
                    {
                        "index": idx,
                        "event_type": event_type,
                        "errors": validation_result.errors,
                        "error_type": "ValidationError",
                    }
                )
                continue

            source = _EVENT_TYPE_TO_SOURCE.get(event_type, f"ecommerce.{event_type}")
            entry = {
                "Source": source,
                "DetailType": event_type,
                "Detail": json.dumps(detail, default=str),
                "EventBusName": self._event_bus_name,
                "Time": datetime.now(UTC),
            }
            valid_entries.append((idx, event_type, entry))

        # Publish valid events in chunks of MAX_BATCH_SIZE
        for chunk_start in range(0, len(valid_entries), self.MAX_BATCH_SIZE):
            chunk = valid_entries[chunk_start : chunk_start + self.MAX_BATCH_SIZE]
            entries = [entry for _, _, entry in chunk]

            response = self._client.put_events(Entries=entries)

            for i, response_entry in enumerate(response.get("Entries", [])):
                original_idx, event_type, _ = chunk[i]

                if "ErrorCode" in response_entry:
                    logger.error(
                        "EventBridge batch entry failed",
                        extra={
                            "batch_index": original_idx,
                            "event_type": event_type,
                            "error_code": response_entry.get("ErrorCode"),
                            "error_message": response_entry.get("ErrorMessage"),
                        },
                    )
                    result.failed.append(
                        {
                            "index": original_idx,
                            "event_type": event_type,
                            "error_code": response_entry.get("ErrorCode"),
                            "error_message": response_entry.get("ErrorMessage"),
                            "error_type": "PublishError",
                        }
                    )
                else:
                    event_id = response_entry.get("EventId", "")
                    result.successful.append(
                        PublishResult(
                            event_id=event_id,
                            event_type=event_type,
                            success=True,
                        )
                    )

        logger.info(
            "Batch publish completed",
            extra={
                "total": result.total,
                "successful": result.success_count,
                "failed": result.failure_count,
            },
        )

        return result

    def _validate_event(self, event_type: str, payload: dict) -> ValidationResult:
        """Validate an event payload against its schema.

        Args:
            event_type: The event type string.
            payload: The event payload dictionary.

        Returns:
            ValidationResult from the schema validator.

        Raises:
            SchemaNotFoundError: If no schema is registered for the event type.
        """
        return self._schema_validator.validate(event_type, payload)
