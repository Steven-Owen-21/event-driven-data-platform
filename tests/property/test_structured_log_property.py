"""Property test for structured log completeness.

Feature: event-driven-data-platform, Property 4: Structured Log Completeness

For any valid event processed by an Event_Consumer, the emitted structured JSON log
SHALL contain all required fields: timestamp, level, request_id, event_type, order_id,
and processing_duration_ms, regardless of the specific event content.

**Validates: Requirements 3.3**
"""

from datetime import datetime

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from src.consumers.structured_logger import StructuredLogger

# --- Strategies ---

# Random event types (simulating various domain events)
event_types = st.sampled_from(
    [
        "order.placed",
        "order.shipped",
        "payment.processed",
        "inventory.updated",
    ]
)

# Random order IDs
order_ids = st.text(
    min_size=1,
    max_size=30,
    alphabet=st.characters(
        whitelist_categories=("L", "N", "Pd"),
    ),
)

# Random request IDs (UUID-like strings)
request_ids = st.text(
    min_size=1,
    max_size=50,
    alphabet=st.characters(
        whitelist_categories=("L", "N", "Pd"),
    ),
)

# Processing durations in milliseconds (positive floats)
processing_durations = st.floats(
    min_value=0.0, max_value=60000.0, allow_nan=False, allow_infinity=False
)

# Log messages
messages = st.text(min_size=1, max_size=200)

# Service names
service_names = st.text(
    min_size=1,
    max_size=30,
    alphabet=st.characters(
        whitelist_categories=("L", "N", "Pd"),
    ),
)

# All required fields that must be present in every structured log entry
REQUIRED_FIELDS = {
    "timestamp",
    "level",
    "request_id",
    "event_type",
    "order_id",
    "processing_duration_ms",
    "service",
    "message",
}


def _is_valid_iso8601(timestamp_str: str) -> bool:
    """Check if a string is a valid ISO 8601 timestamp."""
    try:
        datetime.fromisoformat(timestamp_str)
        return True
    except (ValueError, TypeError):
        return False


# --- Property Tests ---


@pytest.mark.property
@settings(max_examples=50)
@given(
    service_name=service_names,
    request_id=request_ids,
    event_type=event_types,
    order_id=order_ids,
    processing_duration_ms=processing_durations,
    message=messages,
)
def test_info_log_contains_all_required_fields(
    service_name: str,
    request_id: str,
    event_type: str,
    order_id: str,
    processing_duration_ms: float,
    message: str,
) -> None:
    """INFO-level log entries contain all required fields.

    **Validates: Requirements 3.3**
    """
    logger = StructuredLogger(service_name=service_name)
    logger.request_id = request_id

    entry = logger.info(
        message=message,
        event_type=event_type,
        order_id=order_id,
        processing_duration_ms=processing_duration_ms,
    )

    # All required fields must be present
    assert REQUIRED_FIELDS.issubset(
        entry.keys()
    ), f"Missing fields: {REQUIRED_FIELDS - entry.keys()}"

    # Timestamp must be valid ISO 8601
    assert _is_valid_iso8601(
        entry["timestamp"]
    ), f"Invalid ISO 8601 timestamp: {entry['timestamp']}"

    # Level must match the method called
    assert entry["level"] == "INFO"


@pytest.mark.property
@settings(max_examples=50)
@given(
    service_name=service_names,
    request_id=request_ids,
    event_type=event_types,
    order_id=order_ids,
    processing_duration_ms=processing_durations,
    message=messages,
)
def test_warning_log_contains_all_required_fields(
    service_name: str,
    request_id: str,
    event_type: str,
    order_id: str,
    processing_duration_ms: float,
    message: str,
) -> None:
    """WARNING-level log entries contain all required fields.

    **Validates: Requirements 3.3**
    """
    logger = StructuredLogger(service_name=service_name)
    logger.request_id = request_id

    entry = logger.warning(
        message=message,
        event_type=event_type,
        order_id=order_id,
        processing_duration_ms=processing_duration_ms,
    )

    # All required fields must be present
    assert REQUIRED_FIELDS.issubset(
        entry.keys()
    ), f"Missing fields: {REQUIRED_FIELDS - entry.keys()}"

    # Timestamp must be valid ISO 8601
    assert _is_valid_iso8601(
        entry["timestamp"]
    ), f"Invalid ISO 8601 timestamp: {entry['timestamp']}"

    # Level must match the method called
    assert entry["level"] == "WARNING"


@pytest.mark.property
@settings(max_examples=50)
@given(
    service_name=service_names,
    request_id=request_ids,
    event_type=event_types,
    order_id=order_ids,
    processing_duration_ms=processing_durations,
    message=messages,
)
def test_error_log_contains_all_required_fields(
    service_name: str,
    request_id: str,
    event_type: str,
    order_id: str,
    processing_duration_ms: float,
    message: str,
) -> None:
    """ERROR-level log entries contain all required fields.

    **Validates: Requirements 3.3**
    """
    logger = StructuredLogger(service_name=service_name)
    logger.request_id = request_id

    entry = logger.error(
        message=message,
        event_type=event_type,
        order_id=order_id,
        processing_duration_ms=processing_duration_ms,
    )

    # All required fields must be present
    assert REQUIRED_FIELDS.issubset(
        entry.keys()
    ), f"Missing fields: {REQUIRED_FIELDS - entry.keys()}"

    # Timestamp must be valid ISO 8601
    assert _is_valid_iso8601(
        entry["timestamp"]
    ), f"Invalid ISO 8601 timestamp: {entry['timestamp']}"

    # Level must match the method called
    assert entry["level"] == "ERROR"
