"""Unit tests for the ParquetTransformer class.

Tests cover:
- Valid event transformation to Parquet
- Invalid event routing to error prefix
- Batch processing with mixed valid/invalid events
- Partition path generation
- Schema validation integration
"""

import io
import json
from datetime import datetime
from unittest.mock import MagicMock

import pyarrow.parquet as pq
import pytest

from src.schemas.validator import SchemaValidator
from src.transformation.parquet_writer import (
    ParquetTransformer,
    _extract_flattened_fields,
    generate_partition_path,
)


@pytest.fixture
def mock_s3_client():
    """Create a mock S3 client that captures put_object calls."""
    client = MagicMock()
    client.put_object = MagicMock(return_value={"ResponseMetadata": {"HTTPStatusCode": 200}})
    return client


@pytest.fixture
def schema_validator():
    """Create a real schema validator using the project schemas."""
    from pathlib import Path

    schema_dir = Path(__file__).parent.parent.parent / "src" / "schemas"
    return SchemaValidator(schema_dir)


@pytest.fixture
def transformer(mock_s3_client, schema_validator):
    """Create a ParquetTransformer with mock S3 and real schema validator."""
    return ParquetTransformer(
        output_bucket="test-bucket",
        error_prefix="errors/",
        processed_prefix="processed/",
        schema_validator=schema_validator,
        s3_client=mock_s3_client,
    )


def _valid_order_event() -> dict:
    """Return a valid order.placed event payload."""
    return {
        "order_id": "ORD-ABCD1234",
        "customer_id": "CUS-WXYZ5678",
        "customer_tier": "gold",
        "items": [
            {
                "product_id": "PROD-001",
                "product_name": "Widget",
                "category": "electronics",
                "quantity": 2,
                "unit_price": 29.99,
            }
        ],
        "total_value": 59.98,
        "currency": "GBP",
        "timestamp": "2024-06-15T14:30:00+00:00",
        "source_region": "eu-west-1",
    }


def _valid_payment_event() -> dict:
    """Return a valid payment.processed event payload."""
    return {
        "payment_id": "PAY-12345678",
        "order_id": "ORD-ABCD1234",
        "amount": 59.98,
        "currency": "GBP",
        "payment_method": "credit_card",
        "status": "confirmed",
        "timestamp": "2024-06-15T14:31:00+00:00",
    }


class TestParquetTransformerValidEvents:
    """Tests for valid event processing."""

    def test_transform_single_valid_order_event(self, transformer, mock_s3_client):
        """Valid order event should produce a Parquet file at the correct partitioned path."""
        event = _valid_order_event()
        result = transformer.transform_and_write(event, "order.placed")

        assert result.processed_count == 1
        assert result.failed_count == 0
        assert len(result.processed_keys) == 1
        assert len(result.error_keys) == 0

        # Verify S3 was called
        mock_s3_client.put_object.assert_called_once()
        call_kwargs = mock_s3_client.put_object.call_args[1]
        assert call_kwargs["Bucket"] == "test-bucket"
        assert "processed/year=2024/month=06/day=15/event_type=order.placed/" in call_kwargs["Key"]
        assert call_kwargs["Key"].endswith(".parquet")

    def test_transform_valid_order_produces_readable_parquet(self, transformer, mock_s3_client):
        """The written Parquet bytes should be a valid Parquet file with expected columns."""
        event = _valid_order_event()
        transformer.transform_and_write(event, "order.placed")

        # Extract the bytes written to S3
        call_kwargs = mock_s3_client.put_object.call_args[1]
        parquet_bytes = call_kwargs["Body"]

        # Read back and verify
        table = pq.read_table(io.BytesIO(parquet_bytes))
        assert table.num_rows == 1
        assert "event_type" in table.column_names
        assert "order_id" in table.column_names
        assert "customer_id" in table.column_names
        assert "total_value" in table.column_names
        assert "timestamp" in table.column_names
        assert "year" in table.column_names
        assert "month" in table.column_names
        assert "day" in table.column_names

        # Verify values
        assert table.column("event_type").to_pylist() == ["order.placed"]
        assert table.column("order_id").to_pylist() == ["ORD-ABCD1234"]
        assert table.column("customer_tier").to_pylist() == ["gold"]
        assert table.column("item_count").to_pylist() == [1]

    def test_transform_valid_payment_event(self, transformer, mock_s3_client):
        """Payment events should be processed correctly with payment-specific field mapping."""
        event = _valid_payment_event()
        result = transformer.transform_and_write(event, "payment.processed")

        assert result.processed_count == 1
        assert result.failed_count == 0

        call_kwargs = mock_s3_client.put_object.call_args[1]
        assert "event_type=payment.processed/" in call_kwargs["Key"]


class TestParquetTransformerInvalidEvents:
    """Tests for invalid event routing to error prefix."""

    def test_invalid_event_written_to_error_prefix(self, transformer, mock_s3_client):
        """Invalid events should be written as JSON to the error prefix."""
        invalid_event = {"order_id": "BAD-FORMAT"}  # Missing required fields
        result = transformer.transform_and_write(invalid_event, "order.placed")

        assert result.processed_count == 0
        assert result.failed_count == 1
        assert len(result.error_keys) == 1
        assert len(result.errors) == 1

        # Verify error was written to S3
        mock_s3_client.put_object.assert_called_once()
        call_kwargs = mock_s3_client.put_object.call_args[1]
        assert call_kwargs["Key"].startswith("errors/order.placed/")
        assert call_kwargs["Key"].endswith(".json")
        assert call_kwargs["ContentType"] == "application/json"

    def test_invalid_event_error_contains_validation_details(self, transformer, mock_s3_client):
        """Error output should include validation errors and original payload."""
        invalid_event = {"order_id": "BAD-FORMAT"}
        transformer.transform_and_write(invalid_event, "order.placed")

        call_kwargs = mock_s3_client.put_object.call_args[1]
        error_record = json.loads(call_kwargs["Body"])

        assert error_record["event_type"] == "order.placed"
        assert error_record["payload"] == invalid_event
        assert len(error_record["validation_errors"]) > 0
        assert "error_timestamp" in error_record

    def test_unknown_event_type_treated_as_invalid(self, transformer, mock_s3_client):
        """Events with unrecognised types should be routed to error prefix."""
        event = {"some": "data"}
        result = transformer.transform_and_write(event, "unknown.type")

        assert result.processed_count == 0
        assert result.failed_count == 1
        assert "No schema found" in result.errors[0]["validation_errors"][0]


class TestParquetTransformerBatch:
    """Tests for batch processing."""

    def test_batch_with_mixed_valid_and_invalid(self, transformer, mock_s3_client):
        """Batch processing should handle mixed valid/invalid events correctly."""
        events = [
            {"payload": _valid_order_event(), "event_type": "order.placed"},
            {"payload": {"bad": "event"}, "event_type": "order.placed"},
            {"payload": _valid_payment_event(), "event_type": "payment.processed"},
        ]

        result = transformer.transform_batch(events)

        assert result.processed_count == 2
        assert result.failed_count == 1
        assert len(result.processed_keys) == 2  # Different partitions
        assert len(result.error_keys) == 1

    def test_batch_all_valid(self, transformer, mock_s3_client):
        """All-valid batch should produce only processed keys."""
        events = [
            {"payload": _valid_order_event(), "event_type": "order.placed"},
            {"payload": _valid_payment_event(), "event_type": "payment.processed"},
        ]

        result = transformer.transform_batch(events)

        assert result.processed_count == 2
        assert result.failed_count == 0
        assert len(result.error_keys) == 0

    def test_batch_all_invalid(self, transformer, mock_s3_client):
        """All-invalid batch should produce only error keys."""
        events = [
            {"payload": {"bad": "data"}, "event_type": "order.placed"},
            {"payload": {"also": "bad"}, "event_type": "payment.processed"},
        ]

        result = transformer.transform_batch(events)

        assert result.processed_count == 0
        assert result.failed_count == 2
        assert len(result.processed_keys) == 0
        assert len(result.error_keys) == 2

    def test_batch_events_same_partition_grouped(self, transformer, mock_s3_client):
        """Events in the same partition should be written to a single Parquet file."""
        event1 = _valid_order_event()
        event2 = _valid_order_event()
        event2["order_id"] = "ORD-EFGH5678"
        event2["customer_id"] = "CUS-ABCD1234"

        events = [
            {"payload": event1, "event_type": "order.placed"},
            {"payload": event2, "event_type": "order.placed"},
        ]

        result = transformer.transform_batch(events)

        assert result.processed_count == 2
        # Same date + event type = same partition = single file
        assert len(result.processed_keys) == 1

        # Verify the Parquet file contains 2 rows
        parquet_calls = [
            call
            for call in mock_s3_client.put_object.call_args_list
            if call[1]["Key"].endswith(".parquet")
        ]
        assert len(parquet_calls) == 1
        parquet_bytes = parquet_calls[0][1]["Body"]
        table = pq.read_table(io.BytesIO(parquet_bytes))
        assert table.num_rows == 2


class TestGeneratePartitionPath:
    """Tests for the partition path generation utility function."""

    def test_basic_partition_path(self):
        """Standard timestamp produces correct Hive-style path."""
        ts = datetime(2024, 6, 15, 14, 30, 0)
        path = generate_partition_path(ts, "order.placed")
        assert path == "year=2024/month=06/day=15/event_type=order.placed/"

    def test_single_digit_month_padded(self):
        """Single-digit months should be zero-padded."""
        ts = datetime(2024, 1, 5, 10, 0, 0)
        path = generate_partition_path(ts, "payment.processed")
        assert path == "year=2024/month=01/day=05/event_type=payment.processed/"

    def test_year_boundary(self):
        """December 31st at end of year should produce correct year."""
        ts = datetime(2023, 12, 31, 23, 59, 59)
        path = generate_partition_path(ts, "inventory.updated")
        assert path == "year=2023/month=12/day=31/event_type=inventory.updated/"

    def test_leap_day(self):
        """February 29 on leap year should produce valid path."""
        ts = datetime(2024, 2, 29, 12, 0, 0)
        path = generate_partition_path(ts, "order.shipped")
        assert path == "year=2024/month=02/day=29/event_type=order.shipped/"

    def test_midnight_boundary(self):
        """Midnight exactly should use that day's date."""
        ts = datetime(2024, 3, 1, 0, 0, 0)
        path = generate_partition_path(ts, "order.placed")
        assert path == "year=2024/month=03/day=01/event_type=order.placed/"


class TestExtractFlattenedFields:
    """Tests for the event flattening logic."""

    def test_order_placed_extraction(self):
        """Order placed events should extract all relevant fields."""
        event = _valid_order_event()
        fields = _extract_flattened_fields(event, "order.placed")

        assert fields["event_type"] == "order.placed"
        assert fields["order_id"] == "ORD-ABCD1234"
        assert fields["customer_id"] == "CUS-WXYZ5678"
        assert fields["customer_tier"] == "gold"
        assert fields["total_value"] == 59.98
        assert fields["currency"] == "GBP"
        assert fields["item_count"] == 1
        assert fields["source_region"] == "eu-west-1"
        assert fields["year"] == 2024
        assert fields["month"] == 6
        assert fields["day"] == 15

    def test_payment_processed_extraction(self):
        """Payment events should map amount to total_value."""
        event = _valid_payment_event()
        fields = _extract_flattened_fields(event, "payment.processed")

        assert fields["event_type"] == "payment.processed"
        assert fields["order_id"] == "ORD-ABCD1234"
        assert fields["total_value"] == 59.98
        assert fields["customer_id"] == ""
        assert fields["customer_tier"] == ""
