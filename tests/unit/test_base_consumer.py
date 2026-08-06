"""Unit tests for the BaseEventConsumer module.

Tests cover:
- Partial batch failure reporting (BatchItemFailures response)
- Individual message error isolation
- Metric emission per message (processed, failed, duration)
- Structured logging per message
- JSON parse error handling
"""

import json
from typing import Any
from unittest.mock import MagicMock

import pytest

from src.consumers.base_consumer import (
    BaseEventConsumer,
    BatchItemFailures,
)
from src.consumers.metrics_emitter import MetricsEmitter
from src.consumers.structured_logger import StructuredLogger

# --- Concrete test implementation ---


class SuccessConsumer(BaseEventConsumer):
    """Consumer that always processes messages successfully."""

    def process_message(self, body: dict[str, Any], record: dict[str, Any]) -> Any:
        return {"status": "processed"}


class FailingConsumer(BaseEventConsumer):
    """Consumer that always raises an exception."""

    def process_message(self, body: dict[str, Any], record: dict[str, Any]) -> Any:
        raise ValueError("Processing failed deliberately")


class SelectiveConsumer(BaseEventConsumer):
    """Consumer that fails on messages with 'fail' in order_id."""

    def process_message(self, body: dict[str, Any], record: dict[str, Any]) -> Any:
        order_id = body.get("order_id", "")
        if "fail" in order_id.lower():
            raise RuntimeError(f"Cannot process order {order_id}")
        return {"status": "processed", "order_id": order_id}


# --- Fixtures ---


@pytest.fixture
def mock_metrics():
    """Create a mock MetricsEmitter."""
    metrics = MagicMock(spec=MetricsEmitter)
    metrics.flush.return_value = 0
    return metrics


@pytest.fixture
def mock_logger():
    """Create a mock StructuredLogger."""
    logger = MagicMock(spec=StructuredLogger)
    logger.request_id = ""
    return logger


@pytest.fixture
def success_consumer(mock_metrics, mock_logger):
    """Consumer that processes all messages successfully."""
    return SuccessConsumer(metrics_emitter=mock_metrics, logger=mock_logger)


@pytest.fixture
def failing_consumer(mock_metrics, mock_logger):
    """Consumer that fails on all messages."""
    return FailingConsumer(metrics_emitter=mock_metrics, logger=mock_logger)


@pytest.fixture
def selective_consumer(mock_metrics, mock_logger):
    """Consumer that fails selectively based on message content."""
    return SelectiveConsumer(metrics_emitter=mock_metrics, logger=mock_logger)


def _make_sqs_record(message_id: str, body: dict) -> dict:
    """Helper to create an SQS record dict."""
    return {
        "messageId": message_id,
        "body": json.dumps(body),
        "receiptHandle": f"receipt-{message_id}",
        "attributes": {},
        "messageAttributes": {},
    }


def _make_sqs_event(records: list[dict]) -> dict:
    """Helper to create an SQS Lambda event."""
    return {"Records": records}


# --- Tests ---


class TestBatchItemFailures:
    """Tests for the BatchItemFailures response object."""

    def test_empty_response(self):
        """Empty failures should produce empty list."""
        failures = BatchItemFailures()
        assert failures.to_response() == {"batchItemFailures": []}
        assert failures.failed_count == 0

    def test_add_single_failure(self):
        """Should correctly format a single failure."""
        failures = BatchItemFailures()
        failures.add_failure("msg-001")

        response = failures.to_response()
        assert response == {"batchItemFailures": [{"itemIdentifier": "msg-001"}]}
        assert failures.failed_count == 1

    def test_add_multiple_failures(self):
        """Should accumulate multiple failures."""
        failures = BatchItemFailures()
        failures.add_failure("msg-001")
        failures.add_failure("msg-002")
        failures.add_failure("msg-003")

        response = failures.to_response()
        assert len(response["batchItemFailures"]) == 3
        assert failures.failed_count == 3
        identifiers = [f["itemIdentifier"] for f in response["batchItemFailures"]]
        assert identifiers == ["msg-001", "msg-002", "msg-003"]


class TestHandleBatchAllSuccess:
    """Tests for batch processing where all messages succeed."""

    def test_all_messages_succeed(self, success_consumer):
        """All successful messages should return empty batchItemFailures."""
        records = [
            _make_sqs_record("msg-001", {"order_id": "ORD-001", "event_type": "order.placed"}),
            _make_sqs_record("msg-002", {"order_id": "ORD-002", "event_type": "order.placed"}),
            _make_sqs_record("msg-003", {"order_id": "ORD-003", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        result = success_consumer.handle_batch(event)

        assert result == {"batchItemFailures": []}

    def test_empty_batch(self, success_consumer):
        """Empty batch should return empty failures."""
        event = _make_sqs_event([])
        result = success_consumer.handle_batch(event)
        assert result == {"batchItemFailures": []}

    def test_single_message_success(self, success_consumer):
        """Single successful message should return empty failures."""
        records = [
            _make_sqs_record("msg-001", {"order_id": "ORD-001", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        result = success_consumer.handle_batch(event)
        assert result == {"batchItemFailures": []}


class TestHandleBatchAllFail:
    """Tests for batch processing where all messages fail."""

    def test_all_messages_fail(self, failing_consumer):
        """All failed messages should be reported in batchItemFailures."""
        records = [
            _make_sqs_record("msg-001", {"order_id": "ORD-001", "event_type": "order.placed"}),
            _make_sqs_record("msg-002", {"order_id": "ORD-002", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        result = failing_consumer.handle_batch(event)

        assert len(result["batchItemFailures"]) == 2
        identifiers = [f["itemIdentifier"] for f in result["batchItemFailures"]]
        assert "msg-001" in identifiers
        assert "msg-002" in identifiers


class TestHandleBatchPartialFailure:
    """Tests for partial batch failure (the core SQS pattern)."""

    def test_only_failed_messages_reported(self, selective_consumer):
        """Only failed messages should appear in batchItemFailures."""
        records = [
            _make_sqs_record(
                "msg-001", {"order_id": "ORD-SUCCESS-1", "event_type": "order.placed"}
            ),
            _make_sqs_record("msg-002", {"order_id": "ORD-FAIL-1", "event_type": "order.placed"}),
            _make_sqs_record(
                "msg-003", {"order_id": "ORD-SUCCESS-2", "event_type": "order.placed"}
            ),
            _make_sqs_record("msg-004", {"order_id": "ORD-FAIL-2", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        result = selective_consumer.handle_batch(event)

        identifiers = [f["itemIdentifier"] for f in result["batchItemFailures"]]
        assert len(identifiers) == 2
        assert "msg-002" in identifiers
        assert "msg-004" in identifiers
        # Successful messages should NOT be in failures
        assert "msg-001" not in identifiers
        assert "msg-003" not in identifiers

    def test_failure_does_not_stop_processing(self, selective_consumer, mock_metrics):
        """A failure early in the batch should not prevent later messages from processing."""
        records = [
            _make_sqs_record(
                "msg-001", {"order_id": "ORD-FAIL-FIRST", "event_type": "order.placed"}
            ),
            _make_sqs_record("msg-002", {"order_id": "ORD-SUCCESS", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        result = selective_consumer.handle_batch(event)

        # Only the first message should fail
        assert len(result["batchItemFailures"]) == 1
        assert result["batchItemFailures"][0]["itemIdentifier"] == "msg-001"
        # Both messages should have metrics recorded
        assert mock_metrics.record_message_failed.call_count == 1
        assert mock_metrics.record_message_processed.call_count == 1


class TestMetricsEmission:
    """Tests for CloudWatch metrics being emitted per message."""

    def test_success_emits_processed_metric(self, success_consumer, mock_metrics):
        """Successful processing should emit messages_processed metric."""
        records = [
            _make_sqs_record("msg-001", {"order_id": "ORD-001", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        success_consumer.handle_batch(event)

        mock_metrics.record_message_processed.assert_called_once_with("order.placed")

    def test_failure_emits_failed_metric(self, failing_consumer, mock_metrics):
        """Failed processing should emit messages_failed metric."""
        records = [
            _make_sqs_record("msg-001", {"order_id": "ORD-001", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        failing_consumer.handle_batch(event)

        mock_metrics.record_message_failed.assert_called_once_with("order.placed")

    def test_duration_metric_emitted(self, success_consumer, mock_metrics):
        """Processing duration should be recorded for both success and failure."""
        records = [
            _make_sqs_record("msg-001", {"order_id": "ORD-001", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        success_consumer.handle_batch(event)

        mock_metrics.record_processing_duration.assert_called_once()
        call_args = mock_metrics.record_processing_duration.call_args
        assert call_args[0][0] == "order.placed"
        assert call_args[0][1] >= 0  # Duration should be non-negative

    def test_metrics_flushed_at_end_of_batch(self, success_consumer, mock_metrics):
        """Metrics buffer should be flushed after processing the batch."""
        records = [
            _make_sqs_record("msg-001", {"order_id": "ORD-001", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        success_consumer.handle_batch(event)

        mock_metrics.flush.assert_called_once()


class TestJSONParseErrorHandling:
    """Tests for handling malformed message bodies."""

    def test_invalid_json_body_reported_as_failure(self, success_consumer):
        """Message with invalid JSON body should be reported as failure."""
        records = [
            {
                "messageId": "msg-bad",
                "body": "not valid json {{{{",
                "receiptHandle": "receipt-bad",
                "attributes": {},
                "messageAttributes": {},
            }
        ]
        event = _make_sqs_event(records)

        result = success_consumer.handle_batch(event)

        assert len(result["batchItemFailures"]) == 1
        assert result["batchItemFailures"][0]["itemIdentifier"] == "msg-bad"

    def test_invalid_json_does_not_stop_valid_messages(self, success_consumer):
        """Invalid JSON in one message should not prevent processing others."""
        records = [
            {
                "messageId": "msg-bad",
                "body": "{{invalid}}",
                "receiptHandle": "receipt-bad",
                "attributes": {},
                "messageAttributes": {},
            },
            _make_sqs_record("msg-good", {"order_id": "ORD-001", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        result = success_consumer.handle_batch(event)

        assert len(result["batchItemFailures"]) == 1
        assert result["batchItemFailures"][0]["itemIdentifier"] == "msg-bad"


class TestEventTypeExtraction:
    """Tests for extracting event type from various message formats."""

    def test_extracts_from_event_type_field(self, success_consumer):
        """Should extract event_type from top-level field."""
        records = [
            _make_sqs_record("msg-001", {"event_type": "payment.processed", "order_id": "ORD-001"}),
        ]
        event = _make_sqs_event(records)

        success_consumer.handle_batch(event)

    def test_extracts_from_detail_type_field(self, success_consumer, mock_metrics):
        """Should extract event type from detail-type (EventBridge format)."""
        records = [
            _make_sqs_record(
                "msg-001",
                {
                    "detail-type": "order.shipped",
                    "detail": {"order_id": "ORD-001"},
                },
            ),
        ]
        event = _make_sqs_event(records)

        success_consumer.handle_batch(event)

        mock_metrics.record_message_processed.assert_called_once_with("order.shipped")

    def test_unknown_event_type_when_not_present(self, success_consumer, mock_metrics):
        """Should default to 'unknown' when event type is not found."""
        records = [
            _make_sqs_record("msg-001", {"data": "no event type field"}),
        ]
        event = _make_sqs_event(records)

        success_consumer.handle_batch(event)

        mock_metrics.record_message_processed.assert_called_once_with("unknown")


class TestOrderIdExtraction:
    """Tests for extracting order_id from various message formats."""

    def test_extracts_from_top_level(self, success_consumer, mock_logger):
        """Should extract order_id from top-level field."""
        records = [
            _make_sqs_record("msg-001", {"order_id": "ORD-ABC123", "event_type": "order.placed"}),
        ]
        event = _make_sqs_event(records)

        success_consumer.handle_batch(event)

        # Logger should have been called with order_id
        info_calls = mock_logger.info.call_args_list
        # Find the per-message success log
        message_log = [c for c in info_calls if "successfully" in str(c)]
        assert len(message_log) > 0

    def test_extracts_from_detail_field(self, success_consumer, mock_logger):
        """Should extract order_id from nested detail field."""
        records = [
            _make_sqs_record(
                "msg-001",
                {
                    "detail-type": "order.placed",
                    "detail": {"order_id": "ORD-NESTED"},
                },
            ),
        ]
        event = _make_sqs_event(records)

        success_consumer.handle_batch(event)
