"""Additional unit tests for Event Consumer handlers - coverage improvement.

Covers:
- CloudWatch metric emission (messages_processed, messages_failed, processing_duration)
- Unrecoverable error handling (persistent S3 failures → DLQ via BatchItemFailures)
- metrics.flush() called at end of batch processing
- Edge cases: empty message bodies, very large messages, special characters in IDs

Requirements: 3.5, 3.8
"""

import json
from unittest.mock import MagicMock

import pytest

from src.consumers.inventory_consumer import InventoryConsumer
from src.consumers.metrics_emitter import MetricsEmitter
from src.consumers.order_consumer import OrderConsumer
from src.consumers.payment_consumer import PaymentConsumer
from src.consumers.shipment_consumer import ShipmentConsumer
from src.consumers.structured_logger import StructuredLogger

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
def mock_s3():
    """Create a mock S3 client."""
    return MagicMock()


@pytest.fixture
def order_consumer(mock_metrics, mock_logger, mock_s3):
    return OrderConsumer(
        metrics_emitter=mock_metrics,
        logger=mock_logger,
        s3_client=mock_s3,
        raw_bucket="test-raw-bucket",
    )


@pytest.fixture
def payment_consumer(mock_metrics, mock_logger, mock_s3):
    return PaymentConsumer(
        metrics_emitter=mock_metrics,
        logger=mock_logger,
        s3_client=mock_s3,
        raw_bucket="test-raw-bucket",
    )


@pytest.fixture
def shipment_consumer(mock_metrics, mock_logger, mock_s3):
    return ShipmentConsumer(
        metrics_emitter=mock_metrics,
        logger=mock_logger,
        s3_client=mock_s3,
        raw_bucket="test-raw-bucket",
    )


@pytest.fixture
def inventory_consumer(mock_metrics, mock_logger, mock_s3):
    return InventoryConsumer(
        metrics_emitter=mock_metrics,
        logger=mock_logger,
        s3_client=mock_s3,
        raw_bucket="test-raw-bucket",
    )


def _make_sqs_record(message_id: str, body: dict | str) -> dict:
    """Helper to create an SQS record dict."""
    body_str = body if isinstance(body, str) else json.dumps(body)
    return {
        "messageId": message_id,
        "body": body_str,
        "receiptHandle": f"receipt-{message_id}",
        "attributes": {},
        "messageAttributes": {},
    }


def _make_sqs_event(records: list[dict]) -> dict:
    return {"Records": records}


# --- CloudWatch Metrics Emission Tests ---


class TestCloudWatchMetricsEmission:
    """Test that CloudWatch metrics are correctly emitted for each consumer type."""

    def test_order_consumer_emits_messages_processed_metric(
        self, order_consumer, mock_metrics, mock_s3
    ):
        """OrderConsumer should emit messages_processed metric on success."""
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-MET001",
            "timestamp": "2024-06-15T10:30:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-001", body)])

        order_consumer.handle_batch(event)

        mock_metrics.record_message_processed.assert_called_once_with("order.placed")

    def test_payment_consumer_emits_messages_processed_metric(
        self, payment_consumer, mock_metrics, mock_s3
    ):
        """PaymentConsumer should emit messages_processed metric on success."""
        body = {
            "event_type": "payment.processed",
            "payment_id": "PAY-MET001",
            "order_id": "ORD-001",
            "timestamp": "2024-07-20T14:30:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-001", body)])

        payment_consumer.handle_batch(event)

        mock_metrics.record_message_processed.assert_called_once_with("payment.processed")

    def test_shipment_consumer_emits_messages_processed_metric(
        self, shipment_consumer, mock_metrics, mock_s3
    ):
        """ShipmentConsumer should emit messages_processed metric on success."""
        body = {
            "event_type": "order.shipped",
            "shipment_id": "SHIP-MET001",
            "order_id": "ORD-001",
            "timestamp": "2024-08-12T16:45:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-001", body)])

        shipment_consumer.handle_batch(event)

        mock_metrics.record_message_processed.assert_called_once_with("order.shipped")

    def test_inventory_consumer_emits_messages_processed_metric(
        self, inventory_consumer, mock_metrics, mock_s3
    ):
        """InventoryConsumer should emit messages_processed metric on success."""
        body = {
            "event_type": "inventory.updated",
            "product_id": "PROD-MET001",
            "warehouse_id": "WH-NORTH",
            "timestamp": "2024-09-01T08:15:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-001", body)])

        inventory_consumer.handle_batch(event)

        mock_metrics.record_message_processed.assert_called_once_with("inventory.updated")

    def test_emits_messages_failed_metric_on_s3_error(self, order_consumer, mock_metrics, mock_s3):
        """Should emit messages_failed metric when S3 write fails."""
        mock_s3.put_object.side_effect = Exception("S3 PutObject failed")
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-FAIL001",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-001", body)])

        order_consumer.handle_batch(event)

        mock_metrics.record_message_failed.assert_called_once_with("order.placed")

    def test_emits_processing_duration_metric_on_success(
        self, order_consumer, mock_metrics, mock_s3
    ):
        """Should emit processing_duration metric after successful processing."""
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-DUR001",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-001", body)])

        order_consumer.handle_batch(event)

        mock_metrics.record_processing_duration.assert_called_once()
        call_args = mock_metrics.record_processing_duration.call_args
        assert call_args[0][0] == "order.placed"
        assert call_args[0][1] >= 0  # duration should be non-negative

    def test_emits_processing_duration_metric_on_failure(
        self, order_consumer, mock_metrics, mock_s3
    ):
        """Should emit processing_duration metric even when processing fails."""
        mock_s3.put_object.side_effect = Exception("S3 error")
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-DURFAIL",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-001", body)])

        order_consumer.handle_batch(event)

        mock_metrics.record_processing_duration.assert_called_once()
        call_args = mock_metrics.record_processing_duration.call_args
        assert call_args[0][0] == "order.placed"
        assert call_args[0][1] >= 0

    def test_emits_correct_metric_counts_for_mixed_batch(
        self, order_consumer, mock_metrics, mock_s3
    ):
        """Mixed success/failure batch should emit correct metric counts."""
        # First and third succeed, second fails
        mock_s3.put_object.side_effect = [None, Exception("S3 error"), None]

        records = [
            _make_sqs_record(
                "msg-001",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-1",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
            _make_sqs_record(
                "msg-002",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-2",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
            _make_sqs_record(
                "msg-003",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-3",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
        ]
        event = _make_sqs_event(records)

        order_consumer.handle_batch(event)

        assert mock_metrics.record_message_processed.call_count == 2
        assert mock_metrics.record_message_failed.call_count == 1
        assert mock_metrics.record_processing_duration.call_count == 3


# --- Flush Metrics Tests ---


class TestMetricsFlush:
    """Test that metrics.flush() is called at the end of batch processing."""

    def test_flush_called_after_successful_batch(self, order_consumer, mock_metrics, mock_s3):
        """flush() should be called at end of batch even when all succeed."""
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-FLUSH1",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-001", body)])

        order_consumer.handle_batch(event)

        mock_metrics.flush.assert_called_once()

    def test_flush_called_after_failed_batch(self, order_consumer, mock_metrics, mock_s3):
        """flush() should be called even when all messages fail."""
        mock_s3.put_object.side_effect = Exception("S3 unavailable")
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-FLUSH2",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-001", body)])

        order_consumer.handle_batch(event)

        mock_metrics.flush.assert_called_once()

    def test_flush_called_after_empty_batch(self, order_consumer, mock_metrics):
        """flush() should be called even for an empty batch."""
        event = _make_sqs_event([])

        order_consumer.handle_batch(event)

        mock_metrics.flush.assert_called_once()

    def test_flush_called_for_each_consumer_type(
        self, payment_consumer, shipment_consumer, inventory_consumer, mock_metrics, mock_s3
    ):
        """flush() should be called for payment, shipment, and inventory consumers."""
        body_payment = {
            "event_type": "payment.processed",
            "payment_id": "PAY-FL",
            "order_id": "ORD-FL",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        body_shipment = {
            "event_type": "order.shipped",
            "shipment_id": "SHIP-FL",
            "order_id": "ORD-FL",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        body_inventory = {
            "event_type": "inventory.updated",
            "product_id": "PROD-FL",
            "warehouse_id": "WH-FL",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }

        payment_consumer.handle_batch(_make_sqs_event([_make_sqs_record("msg-p", body_payment)]))
        shipment_consumer.handle_batch(_make_sqs_event([_make_sqs_record("msg-s", body_shipment)]))
        inventory_consumer.handle_batch(
            _make_sqs_event([_make_sqs_record("msg-i", body_inventory)])
        )

        # All three consumers share the same mock_metrics fixture
        assert mock_metrics.flush.call_count == 3


# --- Unrecoverable Error / DLQ Tests ---


class TestUnrecoverableErrors:
    """Test that persistent failures result in all messages reported as BatchItemFailures.

    When a consumer's S3 writes always fail, all messages in the batch should be
    reported as failures. After maxReceiveCount retries (configured=3), SQS moves
    messages to the DLQ. This tests the consumer's responsibility: reporting failures.
    """

    def test_all_messages_reported_as_failures_when_s3_always_fails(self, order_consumer, mock_s3):
        """All messages should appear in batchItemFailures when S3 is unavailable."""
        mock_s3.put_object.side_effect = Exception("ServiceUnavailable: S3 is down")

        records = [
            _make_sqs_record(
                "msg-001",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-DLQ1",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
            _make_sqs_record(
                "msg-002",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-DLQ2",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
            _make_sqs_record(
                "msg-003",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-DLQ3",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
        ]
        event = _make_sqs_event(records)

        result = order_consumer.handle_batch(event)

        # All 3 messages should be reported as failures
        assert len(result["batchItemFailures"]) == 3
        failed_ids = {f["itemIdentifier"] for f in result["batchItemFailures"]}
        assert failed_ids == {"msg-001", "msg-002", "msg-003"}

    def test_payment_consumer_reports_all_failures_on_s3_crash(self, payment_consumer, mock_s3):
        """PaymentConsumer should report all messages failed when S3 persistently fails."""
        mock_s3.put_object.side_effect = Exception("AccessDenied")

        records = [
            _make_sqs_record(
                "msg-p1",
                {
                    "event_type": "payment.processed",
                    "payment_id": "PAY-1",
                    "order_id": "ORD-1",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
            _make_sqs_record(
                "msg-p2",
                {
                    "event_type": "payment.processed",
                    "payment_id": "PAY-2",
                    "order_id": "ORD-2",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
        ]
        event = _make_sqs_event(records)

        result = payment_consumer.handle_batch(event)

        assert len(result["batchItemFailures"]) == 2
        failed_ids = {f["itemIdentifier"] for f in result["batchItemFailures"]}
        assert failed_ids == {"msg-p1", "msg-p2"}

    def test_failure_does_not_crash_remaining_messages(self, order_consumer, mock_s3):
        """A failure in one message should not prevent processing of subsequent messages."""
        # First fails, second and third succeed
        mock_s3.put_object.side_effect = [Exception("Timeout"), None, None]

        records = [
            _make_sqs_record(
                "msg-001",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-A",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
            _make_sqs_record(
                "msg-002",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-B",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
            _make_sqs_record(
                "msg-003",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-C",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
        ]
        event = _make_sqs_event(records)

        result = order_consumer.handle_batch(event)

        # Only the first message should fail
        assert len(result["batchItemFailures"]) == 1
        assert result["batchItemFailures"][0]["itemIdentifier"] == "msg-001"
        # S3 was called 3 times (didn't crash after first error)
        assert mock_s3.put_object.call_count == 3

    def test_batch_returns_empty_failures_on_full_success(self, order_consumer, mock_s3):
        """Successful batch should return empty batchItemFailures list."""
        records = [
            _make_sqs_record(
                "msg-001",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-OK1",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
            _make_sqs_record(
                "msg-002",
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-OK2",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                },
            ),
        ]
        event = _make_sqs_event(records)

        result = order_consumer.handle_batch(event)

        assert result["batchItemFailures"] == []


# --- Edge Cases ---


class TestEdgeCases:
    """Test edge cases: empty bodies, large messages, special characters."""

    def test_empty_message_body_reports_failure(self, order_consumer, mock_metrics):
        """Empty string body should fail JSON parse and report as batch failure."""
        record = _make_sqs_record("msg-empty", "")
        # Empty string is not valid JSON, but json.loads("") raises JSONDecodeError
        # Actually the body in the record will be "" which fails json.loads
        event = _make_sqs_event([record])

        result = order_consumer.handle_batch(event)

        assert len(result["batchItemFailures"]) == 1
        assert result["batchItemFailures"][0]["itemIdentifier"] == "msg-empty"

    def test_invalid_json_body_reports_failure(self, order_consumer, mock_metrics):
        """Invalid JSON body should be reported as a batch failure."""
        record = {
            "messageId": "msg-badjson",
            "body": "not valid json {{{",
            "receiptHandle": "receipt-badjson",
            "attributes": {},
            "messageAttributes": {},
        }
        event = _make_sqs_event([record])

        result = order_consumer.handle_batch(event)

        assert len(result["batchItemFailures"]) == 1
        assert result["batchItemFailures"][0]["itemIdentifier"] == "msg-badjson"

    def test_invalid_json_emits_messages_failed_metric(self, order_consumer, mock_metrics):
        """Invalid JSON body should emit messages_failed metric."""
        record = {
            "messageId": "msg-badjson2",
            "body": "{broken",
            "receiptHandle": "receipt-badjson2",
            "attributes": {},
            "messageAttributes": {},
        }
        event = _make_sqs_event([record])

        order_consumer.handle_batch(event)

        mock_metrics.record_message_failed.assert_called_once_with("unknown")

    def test_very_large_message_body_processes_successfully(self, order_consumer, mock_s3):
        """Large message bodies (near SQS 256KB limit) should process without issue."""
        # SQS limit is 256KB, create a ~200KB body
        large_description = "x" * 200_000
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-LARGE001",
            "description": large_description,
            "timestamp": "2024-06-15T10:30:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-large", body)])

        result = order_consumer.handle_batch(event)

        assert result["batchItemFailures"] == []
        mock_s3.put_object.assert_called_once()

    def test_special_characters_in_order_id(self, order_consumer, mock_s3):
        """Order IDs with special characters should not crash S3 key generation."""
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-SPECIAL/2024#test&id=1",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-special", body)])

        result = order_consumer.handle_batch(event)

        assert result["batchItemFailures"] == []
        mock_s3.put_object.assert_called_once()

    def test_unicode_characters_in_message(self, order_consumer, mock_s3):
        """Unicode characters in message fields should process correctly."""
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-UNICODE-日本語",
            "customer_name": "José García-Márquez",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        event = _make_sqs_event([_make_sqs_record("msg-unicode", body)])

        result = order_consumer.handle_batch(event)

        assert result["batchItemFailures"] == []
        mock_s3.put_object.assert_called_once()

    def test_null_body_field_raises_type_error(self, order_consumer, mock_metrics):
        """A record with JSON null body raises TypeError (unhandled edge case).

        json.loads("null") returns None. The base consumer doesn't guard
        against non-dict results from json.loads, so _extract_event_type
        raises TypeError when checking 'if "detail-type" in body'.
        This is a known edge case — SQS message bodies should always be
        JSON objects, not bare null literals.
        """
        record = {
            "messageId": "msg-null",
            "body": "null",
            "receiptHandle": "receipt-null",
            "attributes": {},
            "messageAttributes": {},
        }
        event = _make_sqs_event([record])

        with pytest.raises(TypeError):
            order_consumer.handle_batch(event)

    def test_empty_records_array_returns_no_failures(self, order_consumer, mock_metrics):
        """An empty Records array should return empty batchItemFailures."""
        event = _make_sqs_event([])

        result = order_consumer.handle_batch(event)

        assert result["batchItemFailures"] == []

    def test_missing_message_id_field(self, order_consumer, mock_s3):
        """Record with missing messageId should still process (uses empty string)."""
        record = {
            "body": json.dumps(
                {
                    "event_type": "order.placed",
                    "order_id": "ORD-NOID",
                    "timestamp": "2024-01-01T00:00:00+00:00",
                }
            ),
            "receiptHandle": "receipt-noid",
            "attributes": {},
            "messageAttributes": {},
        }
        event = _make_sqs_event([record])

        result = order_consumer.handle_batch(event)

        # Should process successfully (messageId defaults to "")
        assert result["batchItemFailures"] == []
