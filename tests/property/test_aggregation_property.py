"""Property test for streaming aggregation mathematical correctness.

Feature: event-driven-data-platform, Property 8: Streaming Aggregation Mathematical Correctness

For any non-empty sequence of valid order events within a tumbling window, the
Stream_Processor aggregation logic SHALL compute: order_count equal to the number
of events, total_revenue equal to the sum of all event total_values, and
average_order_value equal to total_revenue divided by order_count, within
floating-point precision tolerance.

**Validates: Requirements 7.3, 7.7**
"""

import math
from datetime import UTC, datetime, timedelta

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from src.streaming.aggregator import OrderRecord, StreamAggregator

# --- Constants ---

# Floating-point comparison tolerance
FLOAT_TOLERANCE = 1e-6


# --- Strategies ---

# Generate timestamps all within the same 1-minute window (a fixed base minute)
BASE_TIMESTAMP = datetime(2024, 6, 15, 10, 30, 0, tzinfo=UTC)


@st.composite
def order_record_in_window(draw: st.DrawFn) -> OrderRecord:
    """Generate an OrderRecord with timestamp within a single 1-minute window."""
    order_id = draw(
        st.text(
            alphabet=st.characters(whitelist_categories=("Lu", "Nd")),
            min_size=5,
            max_size=12,
        ).map(lambda s: f"ORD-{s}")
    )
    total_value = draw(
        st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False)
    )
    # Keep all timestamps within the same 1-minute window
    offset_seconds = draw(st.integers(min_value=0, max_value=59))
    timestamp = BASE_TIMESTAMP + timedelta(seconds=offset_seconds)
    return OrderRecord(order_id=order_id, total_value=total_value, timestamp=timestamp)


@st.composite
def order_record_any_window(draw: st.DrawFn) -> OrderRecord:
    """Generate an OrderRecord with any valid timestamp (may span multiple windows)."""
    order_id = draw(
        st.text(
            alphabet=st.characters(whitelist_categories=("Lu", "Nd")),
            min_size=5,
            max_size=12,
        ).map(lambda s: f"ORD-{s}")
    )
    total_value = draw(
        st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False)
    )
    # Timestamps spanning multiple windows across several hours
    offset_seconds = draw(st.integers(min_value=0, max_value=7200))
    timestamp = BASE_TIMESTAMP + timedelta(seconds=offset_seconds)
    return OrderRecord(order_id=order_id, total_value=total_value, timestamp=timestamp)


# --- Helper ---


def create_aggregator() -> StreamAggregator:
    """Create a StreamAggregator configured for testing (no DynamoDB writes)."""
    # We only test compute_aggregations which is pure logic, no DynamoDB needed
    # Pass a dummy table name since we won't call process_batch
    return StreamAggregator(
        metrics_table="test-metrics",
        window_sizes=[1, 5],
        dynamodb_resource=None,
    )


# --- Property Tests ---


@pytest.mark.property
@settings(max_examples=50, deadline=None)
@given(
    events=st.lists(order_record_in_window(), min_size=1, max_size=50),
)
def test_order_count_equals_event_count(events: list[OrderRecord]) -> None:
    """order_count equals the number of events in the window.

    For any non-empty list of events within a single 1-minute window,
    the aggregation SHALL report order_count equal to len(events) for
    the 1-minute window.

    **Validates: Requirements 7.3, 7.7**
    """
    aggregator = create_aggregator()
    windows = aggregator.compute_aggregations(events)

    # Find the 1-minute window (all events are in the same 1-minute window)
    one_min_windows = [w for w in windows if w.window_size_minutes == 1]

    assert (
        len(one_min_windows) == 1
    ), f"Expected exactly 1 one-minute window, got {len(one_min_windows)}"

    window = one_min_windows[0]
    assert window.order_count == len(
        events
    ), f"order_count={window.order_count} does not equal len(events)={len(events)}"


@pytest.mark.property
@settings(max_examples=50, deadline=None)
@given(
    events=st.lists(order_record_in_window(), min_size=1, max_size=50),
)
def test_total_revenue_equals_sum_of_values(events: list[OrderRecord]) -> None:
    """total_revenue equals sum of all total_value within floating-point tolerance.

    For any non-empty list of events within a single 1-minute window,
    the aggregation SHALL report total_revenue equal to the sum of all
    event total_values.

    **Validates: Requirements 7.3, 7.7**
    """
    aggregator = create_aggregator()
    windows = aggregator.compute_aggregations(events)

    # Find the 1-minute window
    one_min_windows = [w for w in windows if w.window_size_minutes == 1]
    assert len(one_min_windows) == 1

    window = one_min_windows[0]
    expected_total = sum(e.total_value for e in events)

    assert math.isclose(window.total_revenue, expected_total, rel_tol=FLOAT_TOLERANCE), (
        f"total_revenue={window.total_revenue} does not match "
        f"expected sum={expected_total} (tolerance={FLOAT_TOLERANCE})"
    )


@pytest.mark.property
@settings(max_examples=50, deadline=None)
@given(
    events=st.lists(order_record_in_window(), min_size=1, max_size=50),
)
def test_average_order_value_equals_total_divided_by_count(events: list[OrderRecord]) -> None:
    """average_order_value equals total_revenue / order_count within tolerance.

    For any non-empty list of events within a single 1-minute window,
    the aggregation SHALL report average_order_value equal to
    total_revenue / order_count.

    **Validates: Requirements 7.3, 7.7**
    """
    aggregator = create_aggregator()
    windows = aggregator.compute_aggregations(events)

    # Find the 1-minute window
    one_min_windows = [w for w in windows if w.window_size_minutes == 1]
    assert len(one_min_windows) == 1

    window = one_min_windows[0]
    expected_avg = window.total_revenue / window.order_count

    assert math.isclose(window.average_order_value, expected_avg, rel_tol=FLOAT_TOLERANCE), (
        f"average_order_value={window.average_order_value} does not match "
        f"expected avg={expected_avg} (tolerance={FLOAT_TOLERANCE})"
    )


@pytest.mark.property
@settings(max_examples=50, deadline=None)
@given(
    events=st.lists(order_record_any_window(), min_size=2, max_size=50),
)
def test_cross_window_totals_sum_correctly(events: list[OrderRecord]) -> None:
    """Totals across all windows of the same size sum to the overall total.

    For any non-empty list of events (potentially spanning multiple windows),
    the sum of order_count across all 1-minute windows SHALL equal len(events),
    and the sum of total_revenue across all 1-minute windows SHALL equal the
    sum of all event total_values.

    **Validates: Requirements 7.3, 7.7**
    """
    aggregator = create_aggregator()
    windows = aggregator.compute_aggregations(events)

    # Check 1-minute windows
    one_min_windows = [w for w in windows if w.window_size_minutes == 1]

    total_count = sum(w.order_count for w in one_min_windows)
    total_revenue = sum(w.total_revenue for w in one_min_windows)

    expected_count = len(events)
    expected_revenue = sum(e.total_value for e in events)

    assert total_count == expected_count, (
        f"Sum of order_count across 1-min windows ({total_count}) "
        f"does not equal total events ({expected_count})"
    )

    assert math.isclose(total_revenue, expected_revenue, rel_tol=FLOAT_TOLERANCE), (
        f"Sum of total_revenue across 1-min windows ({total_revenue}) "
        f"does not equal sum of values ({expected_revenue}), "
        f"tolerance={FLOAT_TOLERANCE}"
    )


@pytest.mark.property
@settings(max_examples=50, deadline=None)
@given(
    events=st.lists(order_record_any_window(), min_size=2, max_size=50),
)
def test_five_minute_window_totals_sum_correctly(events: list[OrderRecord]) -> None:
    """5-minute window totals across all windows also sum to the overall total.

    Verifies the same mathematical correctness for the 5-minute tumbling window
    aggregations: sum of order_count across all 5-minute windows SHALL equal
    len(events), and sum of total_revenue SHALL equal the total of all values.

    **Validates: Requirements 7.3, 7.7**
    """
    aggregator = create_aggregator()
    windows = aggregator.compute_aggregations(events)

    # Check 5-minute windows
    five_min_windows = [w for w in windows if w.window_size_minutes == 5]

    total_count = sum(w.order_count for w in five_min_windows)
    total_revenue = sum(w.total_revenue for w in five_min_windows)

    expected_count = len(events)
    expected_revenue = sum(e.total_value for e in events)

    assert total_count == expected_count, (
        f"Sum of order_count across 5-min windows ({total_count}) "
        f"does not equal total events ({expected_count})"
    )

    assert math.isclose(total_revenue, expected_revenue, rel_tol=FLOAT_TOLERANCE), (
        f"Sum of total_revenue across 5-min windows ({total_revenue}) "
        f"does not equal sum of values ({expected_revenue}), "
        f"tolerance={FLOAT_TOLERANCE}"
    )
