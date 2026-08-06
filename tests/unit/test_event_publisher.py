"""Unit tests for the EventPublisher module.

Tests cover:
- Single event publishing with validation
- Batch publishing with mixed valid/invalid events
- Structured error handling for validation failures
- EventBridge client error handling
"""

import json
from unittest.mock import MagicMock

import pytest

from src.producers.event_publisher import (
    EventPublisher,
    EventValidationError,
)
from src.schemas.validator import SchemaNotFoundError, SchemaValidator


@pytest.fixture
def schema_validator():
    """Create a SchemaValidator loaded with the project schemas."""
    from pathlib import Path

    schema_dir = Path(__file__).parent.parent.parent / "src" / "schemas"
    return SchemaValidator(schema_dir)


@pytest.fixture
def mock_eventbridge_client():
    """Create a mock EventBridge client."""
    client = MagicMock()
    client.put_events.return_value = {
        "FailedEntryCount": 0,
        "Entries": [{"EventId": "evt-12345678"}],
    }
    return client


@pytest.fixture
def publisher(schema_validator, mock_eventbridge_client):
    """Create an EventPublisher with real validator and mock client."""
    return EventPublisher(
        event_bus_name="ecommerce-analytics",
        schema_validator=schema_validator,
        eventbridge_client=mock_eventbridge_client,
    )


@pytest.fixture
def valid_order_payload():
    """A valid order.placed event payload."""
    return {
        "order_id": "ORD-ABC12345",
        "customer_id": "CUS-DEF67890",
        "customer_tier": "gold",
        "items": [
            {
                "product_id": "PRD-001",
                "product_name": "Widget",
                "category": "electronics",
                "quantity": 2,
                "unit_price": 29.99,
            }
        ],
        "total_value": 59.98,
        "currency": "GBP",
        "timestamp": "2024-01-15T10:30:00Z",
        "source_region": "eu-west-2",
    }


@pytest.fixture
def valid_payment_payload():
    """A valid payment.processed event payload."""
    return {
        "payment_id": "PAY-ABC12345",
        "order_id": "ORD-DEF67890",
        "amount": 59.98,
        "currency": "GBP",
        "payment_method": "credit_card",
        "status": "confirmed",
        "timestamp": "2024-01-15T10:31:00Z",
    }


class TestPublishEvent:
    """Tests for single event publishing."""

    def test_publish_valid_event_succeeds(
        self, publisher, mock_eventbridge_client, valid_order_payload
    ):
        """Valid event should be validated and published successfully."""
        result = publisher.publish_event("order.placed", valid_order_payload)

        assert result.success is True
        assert result.event_id == "evt-12345678"
        assert result.event_type == "order.placed"
        mock_eventbridge_client.put_events.assert_called_once()

    def test_publish_event_sends_correct_entry(
        self, publisher, mock_eventbridge_client, valid_order_payload
    ):
        """Published entry should have correct source, detail-type, and bus name."""
        publisher.publish_event("order.placed", valid_order_payload)

        call_args = mock_eventbridge_client.put_events.call_args
        entries = (
            call_args[1]["Entries"]
            if "Entries" in call_args[1]
            else call_args[0][0] if call_args[0] else call_args[1].get("Entries")
        )

        # Get entries from kwargs
        entries = mock_eventbridge_client.put_events.call_args.kwargs.get(
            "Entries"
        ) or mock_eventbridge_client.put_events.call_args[1].get("Entries")

        assert len(entries) == 1
        entry = entries[0]
        assert entry["Source"] == "ecommerce.orders"
        assert entry["DetailType"] == "order.placed"
        assert entry["EventBusName"] == "ecommerce-analytics"
        # Detail should be JSON string
        detail = json.loads(entry["Detail"])
        assert detail["order_id"] == "ORD-ABC12345"

    def test_publish_invalid_event_raises_validation_error(
        self, publisher, mock_eventbridge_client
    ):
        """Invalid event should raise EventValidationError without publishing."""
        invalid_payload = {"order_id": "bad-format"}  # Missing required fields

        with pytest.raises(EventValidationError) as exc_info:
            publisher.publish_event("order.placed", invalid_payload)

        assert exc_info.value.event_type == "order.placed"
        assert exc_info.value.payload == invalid_payload
        assert len(exc_info.value.errors) > 0
        # Should NOT have called EventBridge
        mock_eventbridge_client.put_events.assert_not_called()

    def test_publish_event_unknown_schema_raises_error(self, publisher, mock_eventbridge_client):
        """Unknown event type should raise SchemaNotFoundError."""
        with pytest.raises(SchemaNotFoundError):
            publisher.publish_event("unknown.event", {"data": "test"})

        mock_eventbridge_client.put_events.assert_not_called()

    def test_publish_event_handles_eventbridge_failure(
        self, publisher, mock_eventbridge_client, valid_order_payload
    ):
        """Should return unsuccessful result when EventBridge rejects."""
        mock_eventbridge_client.put_events.return_value = {
            "FailedEntryCount": 1,
            "Entries": [
                {
                    "ErrorCode": "InternalFailure",
                    "ErrorMessage": "Service unavailable",
                }
            ],
        }

        result = publisher.publish_event("order.placed", valid_order_payload)

        assert result.success is False
        assert result.event_id == ""
        assert result.event_type == "order.placed"

    def test_publish_payment_event(self, publisher, mock_eventbridge_client, valid_payment_payload):
        """Payment events should use the correct source."""
        publisher.publish_event("payment.processed", valid_payment_payload)

        entries = mock_eventbridge_client.put_events.call_args.kwargs.get(
            "Entries"
        ) or mock_eventbridge_client.put_events.call_args[1].get("Entries")
        entry = entries[0]
        assert entry["Source"] == "ecommerce.payments"
        assert entry["DetailType"] == "payment.processed"


class TestPublishBatch:
    """Tests for batch event publishing."""

    def test_batch_publish_all_valid(
        self, publisher, mock_eventbridge_client, valid_order_payload, valid_payment_payload
    ):
        """All valid events in a batch should be published."""
        mock_eventbridge_client.put_events.return_value = {
            "FailedEntryCount": 0,
            "Entries": [
                {"EventId": "evt-001"},
                {"EventId": "evt-002"},
            ],
        }

        events = [
            {"event_type": "order.placed", "detail": valid_order_payload},
            {"event_type": "payment.processed", "detail": valid_payment_payload},
        ]

        result = publisher.publish_batch(events)

        assert result.total == 2
        assert result.success_count == 2
        assert result.failure_count == 0
        assert result.successful[0].event_id == "evt-001"
        assert result.successful[1].event_id == "evt-002"

    def test_batch_publish_with_invalid_events(
        self, publisher, mock_eventbridge_client, valid_order_payload
    ):
        """Invalid events should be reported as failed without blocking valid ones."""
        mock_eventbridge_client.put_events.return_value = {
            "FailedEntryCount": 0,
            "Entries": [{"EventId": "evt-001"}],
        }

        events = [
            {"event_type": "order.placed", "detail": valid_order_payload},
            {"event_type": "order.placed", "detail": {"invalid": "payload"}},
        ]

        result = publisher.publish_batch(events)

        assert result.total == 2
        assert result.success_count == 1
        assert result.failure_count == 1
        assert result.failed[0]["error_type"] == "ValidationError"
        assert result.failed[0]["index"] == 1

    def test_batch_publish_with_unknown_schema(
        self, publisher, mock_eventbridge_client, valid_order_payload
    ):
        """Events with unknown schema should be reported as failed."""
        mock_eventbridge_client.put_events.return_value = {
            "FailedEntryCount": 0,
            "Entries": [{"EventId": "evt-001"}],
        }

        events = [
            {"event_type": "order.placed", "detail": valid_order_payload},
            {"event_type": "unknown.type", "detail": {"data": "test"}},
        ]

        result = publisher.publish_batch(events)

        assert result.total == 2
        assert result.success_count == 1
        assert result.failure_count == 1
        assert result.failed[0]["error_type"] == "SchemaNotFoundError"

    def test_batch_publish_handles_partial_eventbridge_failure(
        self, publisher, mock_eventbridge_client, valid_order_payload, valid_payment_payload
    ):
        """Should handle EventBridge rejecting some entries in a batch."""
        mock_eventbridge_client.put_events.return_value = {
            "FailedEntryCount": 1,
            "Entries": [
                {"EventId": "evt-001"},
                {"ErrorCode": "ThrottlingException", "ErrorMessage": "Rate exceeded"},
            ],
        }

        events = [
            {"event_type": "order.placed", "detail": valid_order_payload},
            {"event_type": "payment.processed", "detail": valid_payment_payload},
        ]

        result = publisher.publish_batch(events)

        assert result.total == 2
        assert result.success_count == 1
        assert result.failure_count == 1
        assert result.failed[0]["error_type"] == "PublishError"
        assert result.failed[0]["error_code"] == "ThrottlingException"

    def test_batch_publish_empty_list(self, publisher, mock_eventbridge_client):
        """Empty batch should return empty result without calling EventBridge."""
        result = publisher.publish_batch([])

        assert result.total == 0
        assert result.success_count == 0
        assert result.failure_count == 0
        mock_eventbridge_client.put_events.assert_not_called()

    def test_batch_publish_respects_max_batch_size(
        self, publisher, mock_eventbridge_client, valid_order_payload
    ):
        """Batches larger than 10 should be chunked into multiple PutEvents calls."""
        # Create a response for each chunk
        mock_eventbridge_client.put_events.side_effect = [
            {
                "FailedEntryCount": 0,
                "Entries": [{"EventId": f"evt-{i:03d}"} for i in range(10)],
            },
            {
                "FailedEntryCount": 0,
                "Entries": [{"EventId": f"evt-{i:03d}"} for i in range(10, 12)],
            },
        ]

        events = [{"event_type": "order.placed", "detail": valid_order_payload} for _ in range(12)]

        result = publisher.publish_batch(events)

        assert result.total == 12
        assert result.success_count == 12
        assert result.failure_count == 0
        # Should have been called twice: 10 + 2
        assert mock_eventbridge_client.put_events.call_count == 2


class TestValidationErrorStructure:
    """Tests for structured validation error handling."""

    def test_validation_error_contains_full_payload(self, publisher):
        """EventValidationError should contain the full rejected payload."""
        bad_payload = {"order_id": "INVALID", "extra_field": "data"}

        with pytest.raises(EventValidationError) as exc_info:
            publisher.publish_event("order.placed", bad_payload)

        assert exc_info.value.payload == bad_payload

    def test_validation_error_contains_event_type(self, publisher):
        """EventValidationError should identify the event type."""
        with pytest.raises(EventValidationError) as exc_info:
            publisher.publish_event("order.placed", {})

        assert exc_info.value.event_type == "order.placed"

    def test_validation_error_contains_error_messages(self, publisher):
        """EventValidationError should contain descriptive error messages."""
        with pytest.raises(EventValidationError) as exc_info:
            publisher.publish_event("order.placed", {})

        # Should have errors about missing required fields
        assert len(exc_info.value.errors) > 0
        error_text = " ".join(exc_info.value.errors)
        # jsonschema reports missing required fields
        assert "required" in error_text.lower() or "is a required property" in error_text.lower()

    def test_validation_error_string_representation(self, publisher):
        """EventValidationError str should be informative."""
        with pytest.raises(EventValidationError) as exc_info:
            publisher.publish_event("order.placed", {})

        error_str = str(exc_info.value)
        assert "order.placed" in error_str
        assert "validation failed" in error_str.lower()
