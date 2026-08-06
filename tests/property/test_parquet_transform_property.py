"""Property test for JSON-to-Parquet transformation with validation routing.

Feature: event-driven-data-platform, Property 6: JSON-to-Parquet Transformation with Validation Routing

For any valid JSON event, the Transformation_Lambda SHALL produce a Parquet file
at the correct partitioned path preserving all fields and data types; and for any
invalid JSON event (failing schema validation), the Transformation_Lambda SHALL
write the event to the error prefix without transformation, ensuring no invalid
data enters the processed data lake.

**Validates: Requirements 5.3, 5.6, 5.7**
"""

import io
import json
from datetime import UTC, datetime
from typing import Any

import pyarrow.parquet as pq
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from src.transformation.parquet_writer import ParquetTransformer

# --- Strategies for generating valid events ---


def _id_strategy(prefix: str, length: int = 8) -> st.SearchStrategy[str]:
    """Generate IDs matching pattern like ORD-XXXXXXXX (uppercase alphanumeric)."""
    charset = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
    return st.text(alphabet=charset, min_size=length, max_size=length).map(lambda s: f"{prefix}{s}")


def _timestamp_strategy() -> st.SearchStrategy[str]:
    """Generate ISO 8601 datetime strings."""
    return st.datetimes(
        min_value=datetime(2020, 1, 1),
        max_value=datetime(2030, 12, 31),
        timezones=st.just(UTC),
    ).map(lambda dt: dt.isoformat())


@st.composite
def valid_order_item(draw: st.DrawFn) -> dict[str, Any]:
    """Generate a valid order item conforming to the OrderItem schema."""
    return {
        "product_id": draw(
            st.text(min_size=1, max_size=20, alphabet="abcdefghijklmnopqrstuvwxyz0123456789-")
        ),
        "product_name": draw(
            st.text(min_size=1, max_size=50, alphabet="abcdefghijklmnopqrstuvwxyz ")
        ),
        "category": draw(st.sampled_from(["electronics", "clothing", "food", "books", "home"])),
        "quantity": draw(st.integers(min_value=1, max_value=100)),
        "unit_price": draw(
            st.floats(min_value=0.01, max_value=10000.0, allow_nan=False, allow_infinity=False)
        ),
    }


@st.composite
def valid_order_placed_event(draw: st.DrawFn) -> dict[str, Any]:
    """Generate a valid order.placed event conforming to the schema."""
    return {
        "order_id": draw(_id_strategy("ORD-")),
        "customer_id": draw(_id_strategy("CUS-")),
        "customer_tier": draw(st.sampled_from(["bronze", "silver", "gold", "platinum"])),
        "items": draw(st.lists(valid_order_item(), min_size=1, max_size=5)),
        "total_value": draw(
            st.floats(min_value=0.01, max_value=100000.0, allow_nan=False, allow_infinity=False)
        ),
        "currency": draw(st.sampled_from(["GBP", "EUR", "USD"])),
        "timestamp": draw(_timestamp_strategy()),
        "source_region": draw(st.sampled_from(["eu-west-1", "eu-west-2", "us-east-1"])),
    }


@st.composite
def valid_payment_processed_event(draw: st.DrawFn) -> dict[str, Any]:
    """Generate a valid payment.processed event conforming to the schema."""
    return {
        "payment_id": draw(_id_strategy("PAY-")),
        "order_id": draw(_id_strategy("ORD-")),
        "amount": draw(
            st.floats(min_value=0.01, max_value=100000.0, allow_nan=False, allow_infinity=False)
        ),
        "currency": draw(st.sampled_from(["GBP", "EUR", "USD"])),
        "payment_method": draw(
            st.sampled_from(["credit_card", "debit_card", "bank_transfer", "paypal"])
        ),
        "status": draw(st.sampled_from(["confirmed", "failed", "refunded"])),
        "timestamp": draw(_timestamp_strategy()),
    }


@st.composite
def valid_order_shipped_event(draw: st.DrawFn) -> dict[str, Any]:
    """Generate a valid order.shipped event conforming to the schema."""
    return {
        "shipment_id": draw(_id_strategy("SHP-")),
        "order_id": draw(_id_strategy("ORD-")),
        "carrier": draw(st.sampled_from(["Royal Mail", "DPD", "Hermes", "FedEx", "UPS"])),
        "tracking_number": draw(
            st.text(min_size=5, max_size=20, alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")
        ),
        "estimated_delivery": draw(_timestamp_strategy()),
        "timestamp": draw(_timestamp_strategy()),
    }


@st.composite
def valid_inventory_updated_event(draw: st.DrawFn) -> dict[str, Any]:
    """Generate a valid inventory.updated event conforming to the schema."""
    return {
        "product_id": draw(_id_strategy("PRD-")),
        "warehouse_id": draw(_id_strategy("WH-", length=6)),
        "quantity_change": draw(st.integers(min_value=-1000, max_value=1000)),
        "new_quantity": draw(st.integers(min_value=0, max_value=100000)),
        "reason": draw(st.sampled_from(["sale", "restock", "adjustment", "return"])),
        "timestamp": draw(_timestamp_strategy()),
    }


@st.composite
def valid_event_with_type(draw: st.DrawFn) -> tuple[dict[str, Any], str]:
    """Generate a random valid event with its corresponding event type string."""
    event_type = draw(
        st.sampled_from(
            [
                "order.placed",
                "payment.processed",
                "order.shipped",
                "inventory.updated",
            ]
        )
    )

    if event_type == "order.placed":
        event = draw(valid_order_placed_event())
    elif event_type == "payment.processed":
        event = draw(valid_payment_processed_event())
    elif event_type == "order.shipped":
        event = draw(valid_order_shipped_event())
    else:
        event = draw(valid_inventory_updated_event())

    return event, event_type


# --- Strategies for generating invalid events ---


@st.composite
def invalid_event_with_type(draw: st.DrawFn) -> tuple[dict[str, Any], str]:
    """Generate an invalid event that will fail schema validation.

    Strategies for invalidity:
    - Missing required fields
    - Wrong types for fields
    - Invalid patterns for ID fields
    """
    event_type = draw(
        st.sampled_from(
            [
                "order.placed",
                "payment.processed",
                "order.shipped",
                "inventory.updated",
            ]
        )
    )

    invalidity_kind = draw(st.sampled_from(["missing_fields", "wrong_types", "invalid_pattern"]))

    if invalidity_kind == "missing_fields":
        # Provide only a subset of required fields (empty dict = all required missing)
        event = {"timestamp": draw(_timestamp_strategy())}
    elif invalidity_kind == "wrong_types":
        # Provide fields with wrong types
        if event_type == "order.placed":
            event = {
                "order_id": 12345,  # should be string
                "customer_id": None,  # should be string
                "customer_tier": "diamond",  # not in enum
                "items": "not_an_array",  # should be array
                "total_value": "expensive",  # should be number
                "currency": "BTC",  # not in enum
                "timestamp": draw(_timestamp_strategy()),
                "source_region": 42,  # should be string
            }
        elif event_type == "payment.processed":
            event = {
                "payment_id": 999,  # should be string
                "order_id": True,  # should be string
                "amount": "lots",  # should be number
                "currency": "DOGE",  # not in enum
                "payment_method": "crypto",  # not in enum
                "status": "pending",  # not in enum
                "timestamp": draw(_timestamp_strategy()),
            }
        elif event_type == "order.shipped":
            event = {
                "shipment_id": [],  # should be string
                "order_id": {},  # should be string
                "carrier": 42,  # should be string
                "tracking_number": False,  # should be string
                "estimated_delivery": 12345,  # should be string
                "timestamp": draw(_timestamp_strategy()),
            }
        else:  # inventory.updated
            event = {
                "product_id": 0,  # should be string
                "warehouse_id": None,  # should be string
                "quantity_change": "five",  # should be integer
                "new_quantity": -1,  # below minimum
                "reason": "theft",  # not in enum
                "timestamp": draw(_timestamp_strategy()),
            }
    else:  # invalid_pattern
        # Provide correct types but invalid patterns for ID fields
        if event_type == "order.placed":
            event = {
                "order_id": "INVALID-ID",  # doesn't match ^ORD-[A-Z0-9]{8}$
                "customer_id": "bad-customer",  # doesn't match ^CUS-[A-Z0-9]{8}$
                "customer_tier": "bronze",
                "items": [
                    {
                        "product_id": "p1",
                        "product_name": "test",
                        "category": "cat",
                        "quantity": 1,
                        "unit_price": 1.0,
                    }
                ],
                "total_value": 10.0,
                "currency": "GBP",
                "timestamp": draw(_timestamp_strategy()),
                "source_region": "eu-west-1",
            }
        elif event_type == "payment.processed":
            event = {
                "payment_id": "NOT-A-PAYMENT",  # doesn't match ^PAY-[A-Z0-9]{8}$
                "order_id": "NOT-AN-ORDER",  # doesn't match ^ORD-[A-Z0-9]{8}$
                "amount": 50.0,
                "currency": "GBP",
                "payment_method": "credit_card",
                "status": "confirmed",
                "timestamp": draw(_timestamp_strategy()),
            }
        elif event_type == "order.shipped":
            event = {
                "shipment_id": "BADSHIP",  # doesn't match ^SHP-[A-Z0-9]{8}$
                "order_id": "BADORD",  # doesn't match ^ORD-[A-Z0-9]{8}$
                "carrier": "Royal Mail",
                "tracking_number": "TRACK123",
                "estimated_delivery": draw(_timestamp_strategy()),
                "timestamp": draw(_timestamp_strategy()),
            }
        else:  # inventory.updated
            event = {
                "product_id": "BADPROD",  # doesn't match ^PRD-[A-Z0-9]{8}$
                "warehouse_id": "BADWH",  # doesn't match ^WH-[A-Z0-9]{6}$
                "quantity_change": 10,
                "new_quantity": 100,
                "reason": "restock",
                "timestamp": draw(_timestamp_strategy()),
            }

    return event, event_type


# --- Mock S3 Client ---


class MockS3Client:
    """Mock S3 client that captures put_object calls."""

    def __init__(self):
        self.objects: dict[str, bytes] = {}
        self.calls: list[dict[str, Any]] = []

    def put_object(self, **kwargs) -> dict[str, Any]:
        key = kwargs["Key"]
        body = kwargs["Body"]
        self.objects[key] = body if isinstance(body, bytes) else body.encode("utf-8")
        self.calls.append(kwargs)
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}


# --- Property Tests ---


@pytest.mark.property
@settings(max_examples=50, deadline=None)
@given(data=valid_event_with_type())
def test_valid_events_produce_parquet_at_correct_path(
    data: tuple[dict[str, Any], str],
) -> None:
    """Valid events are transformed to Parquet and written to the processed prefix.

    For any valid JSON event conforming to its schema, the ParquetTransformer
    SHALL produce a Parquet file at the correct partitioned path with
    processed_count=1, failed_count=0, and an S3 key containing ".parquet".

    **Validates: Requirements 5.3, 5.6, 5.7**
    """
    event, event_type = data

    mock_s3 = MockS3Client()
    transformer = ParquetTransformer(
        output_bucket="test-bucket",
        error_prefix="errors/",
        processed_prefix="processed/",
        s3_client=mock_s3,
    )

    result = transformer.transform_and_write(event, event_type)

    # Property: valid events are processed successfully
    assert result.processed_count == 1, f"Expected processed_count=1, got {result.processed_count}"
    assert result.failed_count == 0, f"Expected failed_count=0, got {result.failed_count}"

    # Property: output key contains .parquet extension
    assert len(result.processed_keys) == 1
    s3_key = result.processed_keys[0]
    assert s3_key.endswith(".parquet"), f"Expected key to end with .parquet, got: {s3_key}"

    # Property: output key starts with processed prefix
    assert s3_key.startswith(
        "processed/"
    ), f"Expected key to start with 'processed/', got: {s3_key}"

    # Property: output key contains correct partition structure
    assert "year=" in s3_key
    assert "month=" in s3_key
    assert "day=" in s3_key
    assert f"event_type={event_type}/" in s3_key

    # Property: the written object is valid Parquet
    written_bytes = mock_s3.objects[s3_key]
    parquet_file = pq.read_table(io.BytesIO(written_bytes))
    assert parquet_file.num_rows == 1

    # Property: no errors written
    assert len(result.error_keys) == 0
    assert len(result.errors) == 0


@pytest.mark.property
@settings(max_examples=50, deadline=None)
@given(data=invalid_event_with_type())
def test_invalid_events_routed_to_error_prefix(
    data: tuple[dict[str, Any], str],
) -> None:
    """Invalid events are routed to the error prefix without Parquet transformation.

    For any invalid JSON event (failing schema validation), the ParquetTransformer
    SHALL write the event to the error prefix with processed_count=0, failed_count=1,
    and the error S3 key starting with the error prefix.

    **Validates: Requirements 5.3, 5.6, 5.7**
    """
    event, event_type = data

    mock_s3 = MockS3Client()
    transformer = ParquetTransformer(
        output_bucket="test-bucket",
        error_prefix="errors/",
        processed_prefix="processed/",
        s3_client=mock_s3,
    )

    result = transformer.transform_and_write(event, event_type)

    # Property: invalid events are not processed
    assert result.processed_count == 0, f"Expected processed_count=0, got {result.processed_count}"
    assert result.failed_count == 1, f"Expected failed_count=1, got {result.failed_count}"

    # Property: error key starts with error prefix
    assert len(result.error_keys) == 1
    error_key = result.error_keys[0]
    assert error_key.startswith(
        "errors/"
    ), f"Expected error key to start with 'errors/', got: {error_key}"

    # Property: no parquet files written
    assert len(result.processed_keys) == 0

    # Property: the error record is valid JSON with expected structure
    written_bytes = mock_s3.objects[error_key]
    error_record = json.loads(written_bytes.decode("utf-8"))
    assert "event_type" in error_record
    assert "payload" in error_record
    assert "validation_errors" in error_record
    assert error_record["event_type"] == event_type
    assert len(error_record["validation_errors"]) > 0
