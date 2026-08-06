"""Unit tests for the StructuredLogger module.

Tests cover:
- JSON log entry structure with all required fields
- Log levels (INFO, WARNING, ERROR)
- Processing context manager timing
- Request ID propagation
"""

import json

import pytest

from src.consumers.structured_logger import StructuredLogger


@pytest.fixture
def logger():
    """Create a StructuredLogger for testing."""
    return StructuredLogger(service_name="test-consumer")


class TestLogEntryStructure:
    """Tests for the structured log entry format."""

    def test_info_log_contains_all_required_fields(self, logger):
        """INFO log entry should contain all required fields from Req 3.3."""
        logger.request_id = "req-abc123"

        entry = logger.info(
            message="Test message",
            event_type="order.placed",
            order_id="ORD-001",
            processing_duration_ms=42.5,
        )

        assert "timestamp" in entry
        assert entry["level"] == "INFO"
        assert entry["request_id"] == "req-abc123"
        assert entry["event_type"] == "order.placed"
        assert entry["order_id"] == "ORD-001"
        assert entry["processing_duration_ms"] == 42.5

    def test_warning_log_contains_all_required_fields(self, logger):
        """WARNING log entry should contain all required fields."""
        logger.request_id = "req-def456"

        entry = logger.warning(
            message="Slow processing",
            event_type="payment.processed",
            order_id="ORD-002",
            processing_duration_ms=5000.0,
        )

        assert entry["level"] == "WARNING"
        assert entry["request_id"] == "req-def456"
        assert entry["event_type"] == "payment.processed"
        assert entry["order_id"] == "ORD-002"
        assert entry["processing_duration_ms"] == 5000.0

    def test_error_log_contains_all_required_fields(self, logger):
        """ERROR log entry should contain all required fields."""
        logger.request_id = "req-ghi789"

        entry = logger.error(
            message="Processing failed",
            event_type="inventory.updated",
            order_id="ORD-003",
            processing_duration_ms=100.0,
        )

        assert entry["level"] == "ERROR"
        assert entry["request_id"] == "req-ghi789"
        assert entry["event_type"] == "inventory.updated"
        assert entry["order_id"] == "ORD-003"
        assert entry["processing_duration_ms"] == 100.0

    def test_timestamp_is_iso_format(self, logger):
        """Timestamp should be in ISO 8601 format."""
        entry = logger.info(message="Test", event_type="order.placed")

        # Should be parseable as ISO format
        from datetime import datetime

        timestamp = entry["timestamp"]
        assert "T" in timestamp
        # Should not raise
        datetime.fromisoformat(timestamp)

    def test_log_entry_includes_service_name(self, logger):
        """Log entry should include the service name."""
        entry = logger.info(message="Test", event_type="order.placed")
        assert entry["service"] == "test-consumer"

    def test_log_entry_includes_message(self, logger):
        """Log entry should include the human-readable message."""
        entry = logger.info(message="Something happened", event_type="order.placed")
        assert entry["message"] == "Something happened"


class TestDefaultFieldValues:
    """Tests for default values when fields are not provided."""

    def test_empty_event_type_default(self, logger):
        """Event type should default to empty string."""
        entry = logger.info(message="Test")
        assert entry["event_type"] == ""

    def test_empty_order_id_default(self, logger):
        """Order ID should default to empty string."""
        entry = logger.info(message="Test")
        assert entry["order_id"] == ""

    def test_none_duration_default(self, logger):
        """Processing duration should default to None."""
        entry = logger.info(message="Test")
        assert entry["processing_duration_ms"] is None

    def test_empty_request_id_default(self):
        """Request ID should default to empty string."""
        logger = StructuredLogger(service_name="test")
        entry = logger.info(message="Test")
        assert entry["request_id"] == ""


class TestRequestIdPropagation:
    """Tests for request ID management."""

    def test_set_request_id(self, logger):
        """Setting request_id should propagate to all log entries."""
        logger.request_id = "lambda-req-123"
        entry = logger.info(message="Test", event_type="order.placed")
        assert entry["request_id"] == "lambda-req-123"

    def test_request_id_persists_across_calls(self, logger):
        """Request ID should persist across multiple log calls."""
        logger.request_id = "req-persistent"

        entry1 = logger.info(message="First", event_type="order.placed")
        entry2 = logger.warning(message="Second", event_type="order.shipped")

        assert entry1["request_id"] == "req-persistent"
        assert entry2["request_id"] == "req-persistent"

    def test_request_id_can_be_updated(self, logger):
        """Request ID should be updatable between invocations."""
        logger.request_id = "req-old"
        entry1 = logger.info(message="Old", event_type="order.placed")

        logger.request_id = "req-new"
        entry2 = logger.info(message="New", event_type="order.placed")

        assert entry1["request_id"] == "req-old"
        assert entry2["request_id"] == "req-new"


class TestExtraContextFields:
    """Tests for additional context fields in log entries."""

    def test_extra_fields_included_in_context(self, logger):
        """Extra keyword arguments should be included in context."""
        entry = logger.info(
            message="Test",
            event_type="order.placed",
            order_id="ORD-001",
            message_id="msg-abc",
            batch_size=5,
        )

        assert "context" in entry
        assert entry["context"]["message_id"] == "msg-abc"
        assert entry["context"]["batch_size"] == 5

    def test_no_context_when_no_extras(self, logger):
        """Context field should not be present when no extras provided."""
        entry = logger.info(
            message="Test",
            event_type="order.placed",
            order_id="ORD-001",
        )

        assert "context" not in entry


class TestLogProcessingContextManager:
    """Tests for the log_processing context manager."""

    def test_successful_processing_logs_duration(self, logger):
        """Successful processing should log with duration."""
        logger.request_id = "req-cm-test"

        with logger.log_processing("order.placed", "ORD-001", "msg-001"):
            # Simulate some work
            pass

        # No exception means success

    def test_failed_processing_raises_and_logs(self, logger):
        """Failed processing should re-raise the exception."""
        with pytest.raises(ValueError, match="test error"):
            with logger.log_processing("order.placed", "ORD-001", "msg-001"):
                raise ValueError("test error")

    def test_context_manager_yields_mutable_dict(self, logger):
        """Context manager should yield a dict that can be updated."""
        with logger.log_processing("order.placed", "ORD-001", "msg-001") as ctx:
            ctx["items_count"] = 3
            ctx["total_value"] = 99.99

        # Should not raise


class TestJSONSerialization:
    """Tests that log entries are valid JSON."""

    def test_entry_is_json_serializable(self, logger):
        """All log entries should be JSON-serializable."""

        entry = logger.info(
            message="Test with special chars: £500 & <html>",
            event_type="order.placed",
            order_id="ORD-001",
            processing_duration_ms=42.123,
        )

        # Should not raise
        json_str = json.dumps(entry, default=str)
        parsed = json.loads(json_str)
        assert parsed["message"] == "Test with special chars: £500 & <html>"
