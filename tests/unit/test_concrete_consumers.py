"""Unit tests for concrete Event Consumer Lambda handlers.

Tests cover:
- OrderConsumer, PaymentConsumer, ShipmentConsumer, InventoryConsumer
- S3 raw event writing with correct partitioned key structure
- Lambda handler entry point instantiation
- Partial batch failure propagation from base class
- Timestamp extraction fallback behaviour

Requirements: 3.1, 3.2
"""

import json
from unittest.mock import MagicMock, patch

import pytest

from src.consumers.inventory_consumer import (
    InventoryConsumer,
)
from src.consumers.inventory_consumer import (
    handler as inventory_handler,
)
from src.consumers.metrics_emitter import MetricsEmitter
from src.consumers.order_consumer import OrderConsumer
from src.consumers.order_consumer import handler as order_handler
from src.consumers.payment_consumer import PaymentConsumer
from src.consumers.payment_consumer import handler as payment_handler
from src.consumers.shipment_consumer import ShipmentConsumer
from src.consumers.shipment_consumer import handler as shipment_handler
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
    """OrderConsumer with mocked dependencies."""
    return OrderConsumer(
        metrics_emitter=mock_metrics,
        logger=mock_logger,
        s3_client=mock_s3,
        raw_bucket="test-raw-bucket",
    )


@pytest.fixture
def payment_consumer(mock_metrics, mock_logger, mock_s3):
    """PaymentConsumer with mocked dependencies."""
    return PaymentConsumer(
        metrics_emitter=mock_metrics,
        logger=mock_logger,
        s3_client=mock_s3,
        raw_bucket="test-raw-bucket",
    )


@pytest.fixture
def shipment_consumer(mock_metrics, mock_logger, mock_s3):
    """ShipmentConsumer with mocked dependencies."""
    return ShipmentConsumer(
        metrics_emitter=mock_metrics,
        logger=mock_logger,
        s3_client=mock_s3,
        raw_bucket="test-raw-bucket",
    )


@pytest.fixture
def inventory_consumer(mock_metrics, mock_logger, mock_s3):
    """InventoryConsumer with mocked dependencies."""
    return InventoryConsumer(
        metrics_emitter=mock_metrics,
        logger=mock_logger,
        s3_client=mock_s3,
        raw_bucket="test-raw-bucket",
    )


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


# --- OrderConsumer Tests ---


class TestOrderConsumer:
    """Tests for the OrderConsumer."""

    def test_writes_raw_event_to_s3(self, order_consumer, mock_s3):
        """Should write the raw event JSON to S3."""
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-ABC12345",
            "customer_id": "CUS-XYZ",
            "total_value": 150.00,
            "timestamp": "2024-06-15T10:30:00+00:00",
        }
        record = {"messageId": "msg-001"}

        result = order_consumer.process_message(body, record)

        mock_s3.put_object.assert_called_once()
        call_kwargs = mock_s3.put_object.call_args[1]
        assert call_kwargs["Bucket"] == "test-raw-bucket"
        assert "year=2024/month=06/day=15" in call_kwargs["Key"]
        assert "event_type=order_placed" in call_kwargs["Key"]
        assert call_kwargs["ContentType"] == "application/json"
        assert result["bucket"] == "test-raw-bucket"

    def test_s3_key_contains_order_id(self, order_consumer, mock_s3):
        """S3 key filename should include the order ID."""
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-TEST001",
            "timestamp": "2024-01-20T08:00:00+00:00",
        }
        record = {"messageId": "msg-001"}

        order_consumer.process_message(body, record)

        call_kwargs = mock_s3.put_object.call_args[1]
        assert "ORD-TEST001" in call_kwargs["Key"]

    def test_handles_eventbridge_envelope_format(self, order_consumer, mock_s3):
        """Should handle EventBridge wrapped messages (detail-type + detail)."""
        body = {
            "detail-type": "order.placed",
            "detail": {
                "order_id": "ORD-EB001",
                "timestamp": "2024-03-10T12:00:00+00:00",
            },
        }
        record = {"messageId": "msg-002"}

        order_consumer.process_message(body, record)

        mock_s3.put_object.assert_called_once()
        call_kwargs = mock_s3.put_object.call_args[1]
        assert "event_type=order_placed" in call_kwargs["Key"]

    def test_falls_back_to_current_time_for_invalid_timestamp(self, order_consumer, mock_s3):
        """Should use current UTC time if timestamp is missing or invalid."""
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-NOTIME",
        }
        record = {"messageId": "msg-003"}

        order_consumer.process_message(body, record)

        mock_s3.put_object.assert_called_once()
        call_kwargs = mock_s3.put_object.call_args[1]
        # Should still have a valid partitioned key
        assert "year=" in call_kwargs["Key"]
        assert "month=" in call_kwargs["Key"]
        assert "day=" in call_kwargs["Key"]

    def test_batch_processing_with_partial_failure(self, order_consumer, mock_s3):
        """Should report only failed messages via BatchItemFailures."""
        # Make S3 fail on second call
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

        result = order_consumer.handle_batch(event)

        assert len(result["batchItemFailures"]) == 1
        assert result["batchItemFailures"][0]["itemIdentifier"] == "msg-002"


# --- PaymentConsumer Tests ---


class TestPaymentConsumer:
    """Tests for the PaymentConsumer."""

    def test_writes_raw_event_to_s3(self, payment_consumer, mock_s3):
        """Should write the raw payment event to S3."""
        body = {
            "event_type": "payment.processed",
            "payment_id": "PAY-001",
            "order_id": "ORD-001",
            "amount": 99.99,
            "status": "confirmed",
            "timestamp": "2024-07-20T14:30:00+00:00",
        }
        record = {"messageId": "msg-001"}

        result = payment_consumer.process_message(body, record)

        mock_s3.put_object.assert_called_once()
        call_kwargs = mock_s3.put_object.call_args[1]
        assert call_kwargs["Bucket"] == "test-raw-bucket"
        assert "year=2024/month=07/day=20" in call_kwargs["Key"]
        assert "event_type=payment_processed" in call_kwargs["Key"]
        assert "PAY-001" in call_kwargs["Key"]
        assert result["bucket"] == "test-raw-bucket"

    def test_metadata_includes_payment_id(self, payment_consumer, mock_s3):
        """S3 object metadata should include the payment ID."""
        body = {
            "event_type": "payment.processed",
            "payment_id": "PAY-META",
            "order_id": "ORD-META",
            "timestamp": "2024-02-28T23:59:00+00:00",
        }
        record = {"messageId": "msg-meta"}

        payment_consumer.process_message(body, record)

        call_kwargs = mock_s3.put_object.call_args[1]
        assert call_kwargs["Metadata"]["payment_id"] == "PAY-META"
        assert call_kwargs["Metadata"]["order_id"] == "ORD-META"

    def test_handles_eventbridge_envelope(self, payment_consumer, mock_s3):
        """Should handle EventBridge wrapped payment messages."""
        body = {
            "detail-type": "payment.processed",
            "detail": {
                "payment_id": "PAY-EB01",
                "order_id": "ORD-EB01",
                "timestamp": "2024-04-01T09:00:00+00:00",
            },
        }
        record = {"messageId": "msg-eb"}

        payment_consumer.process_message(body, record)

        call_kwargs = mock_s3.put_object.call_args[1]
        assert "event_type=payment_processed" in call_kwargs["Key"]


# --- ShipmentConsumer Tests ---


class TestShipmentConsumer:
    """Tests for the ShipmentConsumer."""

    def test_writes_raw_event_to_s3(self, shipment_consumer, mock_s3):
        """Should write the raw shipment event to S3."""
        body = {
            "event_type": "order.shipped",
            "shipment_id": "SHIP-001",
            "order_id": "ORD-001",
            "carrier": "Royal Mail",
            "tracking_number": "RM123456789GB",
            "timestamp": "2024-08-12T16:45:00+00:00",
        }
        record = {"messageId": "msg-001"}

        result = shipment_consumer.process_message(body, record)

        mock_s3.put_object.assert_called_once()
        call_kwargs = mock_s3.put_object.call_args[1]
        assert call_kwargs["Bucket"] == "test-raw-bucket"
        assert "year=2024/month=08/day=12" in call_kwargs["Key"]
        assert "event_type=order_shipped" in call_kwargs["Key"]
        assert "SHIP-001" in call_kwargs["Key"]
        assert result["bucket"] == "test-raw-bucket"

    def test_metadata_includes_shipment_id(self, shipment_consumer, mock_s3):
        """S3 object metadata should include shipment details."""
        body = {
            "event_type": "order.shipped",
            "shipment_id": "SHIP-META",
            "order_id": "ORD-META",
            "timestamp": "2024-12-25T00:00:00+00:00",
        }
        record = {"messageId": "msg-meta"}

        shipment_consumer.process_message(body, record)

        call_kwargs = mock_s3.put_object.call_args[1]
        assert call_kwargs["Metadata"]["shipment_id"] == "SHIP-META"
        assert call_kwargs["Metadata"]["order_id"] == "ORD-META"


# --- InventoryConsumer Tests ---


class TestInventoryConsumer:
    """Tests for the InventoryConsumer."""

    def test_writes_raw_event_to_s3(self, inventory_consumer, mock_s3):
        """Should write the raw inventory event to S3."""
        body = {
            "event_type": "inventory.updated",
            "product_id": "PROD-001",
            "warehouse_id": "WH-NORTH",
            "quantity_change": -5,
            "new_quantity": 95,
            "reason": "sale",
            "timestamp": "2024-09-01T08:15:00+00:00",
        }
        record = {"messageId": "msg-001"}

        result = inventory_consumer.process_message(body, record)

        mock_s3.put_object.assert_called_once()
        call_kwargs = mock_s3.put_object.call_args[1]
        assert call_kwargs["Bucket"] == "test-raw-bucket"
        assert "year=2024/month=09/day=01" in call_kwargs["Key"]
        assert "event_type=inventory_updated" in call_kwargs["Key"]
        assert "PROD-001" in call_kwargs["Key"]
        assert result["bucket"] == "test-raw-bucket"

    def test_metadata_includes_product_and_warehouse(self, inventory_consumer, mock_s3):
        """S3 object metadata should include product and warehouse IDs."""
        body = {
            "event_type": "inventory.updated",
            "product_id": "PROD-META",
            "warehouse_id": "WH-META",
            "timestamp": "2024-05-15T12:00:00+00:00",
        }
        record = {"messageId": "msg-meta"}

        inventory_consumer.process_message(body, record)

        call_kwargs = mock_s3.put_object.call_args[1]
        assert call_kwargs["Metadata"]["product_id"] == "PROD-META"
        assert call_kwargs["Metadata"]["warehouse_id"] == "WH-META"

    def test_handles_eventbridge_envelope(self, inventory_consumer, mock_s3):
        """Should handle EventBridge wrapped inventory messages."""
        body = {
            "detail-type": "inventory.updated",
            "detail": {
                "product_id": "PROD-EB",
                "warehouse_id": "WH-EB",
                "timestamp": "2024-11-30T23:00:00+00:00",
            },
        }
        record = {"messageId": "msg-eb"}

        inventory_consumer.process_message(body, record)

        call_kwargs = mock_s3.put_object.call_args[1]
        assert "event_type=inventory_updated" in call_kwargs["Key"]


# --- Lambda Handler Entry Point Tests ---


class TestLambdaHandlers:
    """Tests for the Lambda handler entry points."""

    @patch("src.consumers.order_consumer.boto3.client")
    def test_order_handler_processes_batch(self, mock_boto3):
        """Order handler should instantiate consumer and process batch."""
        mock_s3 = MagicMock()
        mock_boto3.return_value = mock_s3

        event = _make_sqs_event(
            [
                _make_sqs_record(
                    "msg-001",
                    {
                        "event_type": "order.placed",
                        "order_id": "ORD-H1",
                        "timestamp": "2024-01-01T00:00:00+00:00",
                    },
                ),
            ]
        )
        context = MagicMock()
        context.aws_request_id = "req-123"

        result = order_handler(event, context)

        assert "batchItemFailures" in result
        assert result["batchItemFailures"] == []

    @patch("src.consumers.payment_consumer.boto3.client")
    def test_payment_handler_processes_batch(self, mock_boto3):
        """Payment handler should instantiate consumer and process batch."""
        mock_s3 = MagicMock()
        mock_boto3.return_value = mock_s3

        event = _make_sqs_event(
            [
                _make_sqs_record(
                    "msg-001",
                    {
                        "event_type": "payment.processed",
                        "payment_id": "PAY-H1",
                        "order_id": "ORD-H1",
                        "timestamp": "2024-01-01T00:00:00+00:00",
                    },
                ),
            ]
        )
        context = MagicMock()
        context.aws_request_id = "req-456"

        result = payment_handler(event, context)

        assert "batchItemFailures" in result
        assert result["batchItemFailures"] == []

    @patch("src.consumers.shipment_consumer.boto3.client")
    def test_shipment_handler_processes_batch(self, mock_boto3):
        """Shipment handler should instantiate consumer and process batch."""
        mock_s3 = MagicMock()
        mock_boto3.return_value = mock_s3

        event = _make_sqs_event(
            [
                _make_sqs_record(
                    "msg-001",
                    {
                        "event_type": "order.shipped",
                        "shipment_id": "SHIP-H1",
                        "order_id": "ORD-H1",
                        "timestamp": "2024-01-01T00:00:00+00:00",
                    },
                ),
            ]
        )
        context = MagicMock()
        context.aws_request_id = "req-789"

        result = shipment_handler(event, context)

        assert "batchItemFailures" in result
        assert result["batchItemFailures"] == []

    @patch("src.consumers.inventory_consumer.boto3.client")
    def test_inventory_handler_processes_batch(self, mock_boto3):
        """Inventory handler should instantiate consumer and process batch."""
        mock_s3 = MagicMock()
        mock_boto3.return_value = mock_s3

        event = _make_sqs_event(
            [
                _make_sqs_record(
                    "msg-001",
                    {
                        "event_type": "inventory.updated",
                        "product_id": "PROD-H1",
                        "warehouse_id": "WH-H1",
                        "timestamp": "2024-01-01T00:00:00+00:00",
                    },
                ),
            ]
        )
        context = MagicMock()
        context.aws_request_id = "req-101"

        result = inventory_handler(event, context)

        assert "batchItemFailures" in result
        assert result["batchItemFailures"] == []


# --- S3 Key Partitioning Tests ---


class TestS3KeyPartitioning:
    """Tests for correct S3 key generation and partitioning."""

    def test_key_uses_hive_style_partitioning(self, order_consumer, mock_s3):
        """S3 key should follow year=YYYY/month=MM/day=DD/event_type=TYPE/ format."""
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-PART",
            "timestamp": "2024-12-31T23:59:59+00:00",
        }
        record = {"messageId": "msg-001"}

        order_consumer.process_message(body, record)

        call_kwargs = mock_s3.put_object.call_args[1]
        key = call_kwargs["Key"]
        assert key.startswith("year=2024/month=12/day=31/event_type=order_placed/")
        assert key.endswith(".json")

    def test_key_replaces_dots_in_event_type(self, payment_consumer, mock_s3):
        """Dots in event type should be replaced with underscores for S3 compatibility."""
        body = {
            "event_type": "payment.processed",
            "payment_id": "PAY-DOT",
            "timestamp": "2024-06-01T00:00:00+00:00",
        }
        record = {"messageId": "msg-001"}

        payment_consumer.process_message(body, record)

        call_kwargs = mock_s3.put_object.call_args[1]
        key = call_kwargs["Key"]
        assert "event_type=payment_processed" in key
        assert "payment.processed" not in key

    def test_key_handles_midnight_boundary(self, order_consumer, mock_s3):
        """Should correctly partition events at midnight."""
        body = {
            "event_type": "order.placed",
            "order_id": "ORD-MIDNIGHT",
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        record = {"messageId": "msg-001"}

        order_consumer.process_message(body, record)

        call_kwargs = mock_s3.put_object.call_args[1]
        key = call_kwargs["Key"]
        assert "year=2024/month=01/day=01" in key
