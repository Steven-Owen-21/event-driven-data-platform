"""Unit tests for the Kinesis stream aggregator.

Tests cover:
- Kinesis record parsing (base64 JSON decoding)
- Tumbling window assignment (1-minute and 5-minute boundaries)
- Aggregation logic (order_count, total_revenue, average_order_value)
- DynamoDB write format with TTL
- Poisoned record handling (malformed JSON, missing fields)
- Lambda handler entry point
"""

import base64
import json
import time
from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest

from src.streaming.aggregator import (
    TTL_SECONDS,
    OrderRecord,
    StreamAggregator,
    WindowMetrics,
    handler,
)

# --- Test helpers ---


def _make_kinesis_record(
    payload: dict,
    sequence_number: str = "seq-001",
    partition_key: str = "partition-1",
    event_id: str = "event-001",
) -> dict:
    """Create a Kinesis record dict with base64-encoded JSON data."""
    data = base64.b64encode(json.dumps(payload).encode("utf-8")).decode("utf-8")
    return {
        "kinesis": {
            "data": data,
            "sequenceNumber": sequence_number,
            "partitionKey": partition_key,
        },
        "eventID": event_id,
    }


def _make_order_payload(
    order_id: str = "ORD-TEST0001",
    total_value: float = 99.99,
    timestamp: str = "2024-01-15T10:30:00+00:00",
) -> dict:
    """Create a valid order event payload."""
    return {
        "order_id": order_id,
        "customer_id": "CUS-ABCD1234",
        "total_value": total_value,
        "currency": "GBP",
        "timestamp": timestamp,
    }


def _create_mock_dynamodb():
    """Create a mock DynamoDB resource and table."""
    mock_resource = MagicMock()
    mock_table = MagicMock()
    mock_batch_writer = MagicMock()
    mock_batch_writer.__enter__ = MagicMock(return_value=mock_batch_writer)
    mock_batch_writer.__exit__ = MagicMock(return_value=False)
    mock_table.batch_writer.return_value = mock_batch_writer
    mock_resource.Table.return_value = mock_table
    return mock_resource, mock_table, mock_batch_writer


# --- Tests: Record Parsing ---


class TestRecordParsing:
    """Tests for Kinesis record parsing."""

    def test_parse_valid_record_iso_timestamp(self):
        """Valid record with ISO 8601 timestamp is parsed correctly."""
        payload = _make_order_payload(
            order_id="ORD-ABC12345",
            total_value=150.50,
            timestamp="2024-03-20T14:25:00+00:00",
        )
        record = _make_kinesis_record(payload)
        mock_resource, _, _ = _create_mock_dynamodb()

        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)
        parsed = aggregator._parse_kinesis_record(record)

        assert parsed.order_id == "ORD-ABC12345"
        assert parsed.total_value == 150.50
        assert parsed.timestamp == datetime(2024, 3, 20, 14, 25, 0, tzinfo=UTC)

    def test_parse_valid_record_naive_timestamp(self):
        """Record with naive timestamp gets UTC assumed."""
        payload = _make_order_payload(timestamp="2024-01-15T10:30:00")
        record = _make_kinesis_record(payload)
        mock_resource, _, _ = _create_mock_dynamodb()

        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)
        parsed = aggregator._parse_kinesis_record(record)

        assert parsed.timestamp.tzinfo == UTC

    def test_parse_valid_record_epoch_timestamp(self):
        """Record with epoch timestamp is parsed correctly."""
        epoch_ts = 1705315800  # 2024-01-15T10:30:00 UTC
        payload = {
            "order_id": "ORD-EPOCH001",
            "total_value": 75.0,
            "timestamp": epoch_ts,
        }
        record = _make_kinesis_record(payload)
        mock_resource, _, _ = _create_mock_dynamodb()

        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)
        parsed = aggregator._parse_kinesis_record(record)

        assert parsed.order_id == "ORD-EPOCH001"
        assert parsed.total_value == 75.0
        assert parsed.timestamp.tzinfo == UTC

    def test_parse_malformed_json_raises(self):
        """Malformed JSON data raises JSONDecodeError."""
        record = {
            "kinesis": {
                "data": base64.b64encode(b"not valid json").decode("utf-8"),
                "sequenceNumber": "seq-001",
                "partitionKey": "pk-1",
            },
            "eventID": "evt-001",
        }
        mock_resource, _, _ = _create_mock_dynamodb()

        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        with pytest.raises(json.JSONDecodeError):
            aggregator._parse_kinesis_record(record)

    def test_parse_missing_order_id_raises(self):
        """Missing order_id field raises KeyError."""
        payload = {"total_value": 50.0, "timestamp": "2024-01-15T10:30:00+00:00"}
        record = _make_kinesis_record(payload)
        mock_resource, _, _ = _create_mock_dynamodb()

        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        with pytest.raises(KeyError):
            aggregator._parse_kinesis_record(record)

    def test_parse_missing_total_value_raises(self):
        """Missing total_value field raises KeyError."""
        payload = {"order_id": "ORD-TEST0001", "timestamp": "2024-01-15T10:30:00+00:00"}
        record = _make_kinesis_record(payload)
        mock_resource, _, _ = _create_mock_dynamodb()

        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        with pytest.raises(KeyError):
            aggregator._parse_kinesis_record(record)

    def test_parse_invalid_total_value_raises(self):
        """Non-numeric total_value raises ValueError."""
        payload = _make_order_payload()
        payload["total_value"] = "not_a_number"
        record = _make_kinesis_record(payload)
        mock_resource, _, _ = _create_mock_dynamodb()

        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        with pytest.raises(ValueError):
            aggregator._parse_kinesis_record(record)


# --- Tests: Window Assignment ---


class TestWindowAssignment:
    """Tests for tumbling window assignment logic."""

    def test_1_minute_window_alignment(self):
        """Events within the same minute share a window."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        ts = datetime(2024, 1, 15, 10, 30, 45, tzinfo=UTC)
        window_key, window_start, window_end = aggregator._assign_window(ts, 1)

        assert window_key == "1min_2024-01-15T10:30"
        assert window_start == datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC)
        assert window_end == datetime(2024, 1, 15, 10, 31, 0, tzinfo=UTC)

    def test_5_minute_window_alignment(self):
        """Events within the same 5-minute interval share a window."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        ts = datetime(2024, 1, 15, 10, 33, 0, tzinfo=UTC)
        window_key, window_start, window_end = aggregator._assign_window(ts, 5)

        assert window_key == "5min_2024-01-15T10:30"
        assert window_start == datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC)
        assert window_end == datetime(2024, 1, 15, 10, 35, 0, tzinfo=UTC)

    def test_window_boundary_start(self):
        """Event at exact window start is assigned to that window."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        ts = datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC)
        window_key, window_start, _ = aggregator._assign_window(ts, 1)

        assert window_key == "1min_2024-01-15T10:30"
        assert window_start == ts

    def test_different_minutes_different_windows(self):
        """Events in different minutes get different 1-minute windows."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        ts1 = datetime(2024, 1, 15, 10, 30, 59, tzinfo=UTC)
        ts2 = datetime(2024, 1, 15, 10, 31, 0, tzinfo=UTC)

        key1, _, _ = aggregator._assign_window(ts1, 1)
        key2, _, _ = aggregator._assign_window(ts2, 1)

        assert key1 != key2
        assert key1 == "1min_2024-01-15T10:30"
        assert key2 == "1min_2024-01-15T10:31"

    def test_5_minute_boundary_edge_case(self):
        """Events at xx:04:59 and xx:05:00 land in different 5-minute windows."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        ts_before = datetime(2024, 1, 15, 10, 4, 59, tzinfo=UTC)
        ts_at = datetime(2024, 1, 15, 10, 5, 0, tzinfo=UTC)

        key_before, start_before, end_before = aggregator._assign_window(ts_before, 5)
        key_at, start_at, end_at = aggregator._assign_window(ts_at, 5)

        assert key_before == "5min_2024-01-15T10:00"
        assert key_at == "5min_2024-01-15T10:05"
        assert start_before == datetime(2024, 1, 15, 10, 0, 0, tzinfo=UTC)
        assert end_before == datetime(2024, 1, 15, 10, 5, 0, tzinfo=UTC)
        assert start_at == datetime(2024, 1, 15, 10, 5, 0, tzinfo=UTC)
        assert end_at == datetime(2024, 1, 15, 10, 10, 0, tzinfo=UTC)

    def test_midnight_boundary_window_assignment(self):
        """Events near midnight are assigned to correct windows across day boundary."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        ts_before_midnight = datetime(2024, 1, 15, 23, 59, 59, tzinfo=UTC)
        ts_after_midnight = datetime(2024, 1, 16, 0, 0, 0, tzinfo=UTC)

        key_before, _, _ = aggregator._assign_window(ts_before_midnight, 1)
        key_after, _, _ = aggregator._assign_window(ts_after_midnight, 1)

        assert key_before == "1min_2024-01-15T23:59"
        assert key_after == "1min_2024-01-16T00:00"

    def test_5_minute_window_at_exact_boundary(self):
        """Event at exact 5-minute boundary start belongs to that window."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(metrics_table="test-metrics", dynamodb_resource=mock_resource)

        ts = datetime(2024, 1, 15, 10, 35, 0, tzinfo=UTC)
        window_key, window_start, window_end = aggregator._assign_window(ts, 5)

        assert window_key == "5min_2024-01-15T10:35"
        assert window_start == datetime(2024, 1, 15, 10, 35, 0, tzinfo=UTC)
        assert window_end == datetime(2024, 1, 15, 10, 40, 0, tzinfo=UTC)


# --- Tests: Aggregation Logic ---


class TestAggregation:
    """Tests for window aggregation computation."""

    def test_single_event_aggregation(self):
        """Single event produces correct aggregation."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        events = [
            OrderRecord(
                order_id="ORD-001",
                total_value=100.0,
                timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC),
            )
        ]

        windows = aggregator.compute_aggregations(events)

        assert len(windows) == 1
        assert windows[0].order_count == 1
        assert windows[0].total_revenue == 100.0
        assert windows[0].average_order_value == 100.0

    def test_multiple_events_same_window(self):
        """Multiple events in same window are aggregated correctly."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        events = [
            OrderRecord(
                order_id="ORD-001",
                total_value=100.0,
                timestamp=datetime(2024, 1, 15, 10, 30, 10, tzinfo=UTC),
            ),
            OrderRecord(
                order_id="ORD-002",
                total_value=200.0,
                timestamp=datetime(2024, 1, 15, 10, 30, 20, tzinfo=UTC),
            ),
            OrderRecord(
                order_id="ORD-003",
                total_value=300.0,
                timestamp=datetime(2024, 1, 15, 10, 30, 45, tzinfo=UTC),
            ),
        ]

        windows = aggregator.compute_aggregations(events)

        assert len(windows) == 1
        assert windows[0].order_count == 3
        assert windows[0].total_revenue == 600.0
        assert windows[0].average_order_value == pytest.approx(200.0)

    def test_events_across_multiple_windows(self):
        """Events spanning two 1-minute windows produce separate aggregations."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        events = [
            OrderRecord(
                order_id="ORD-001",
                total_value=50.0,
                timestamp=datetime(2024, 1, 15, 10, 30, 30, tzinfo=UTC),
            ),
            OrderRecord(
                order_id="ORD-002",
                total_value=75.0,
                timestamp=datetime(2024, 1, 15, 10, 31, 15, tzinfo=UTC),
            ),
        ]

        windows = aggregator.compute_aggregations(events)

        assert len(windows) == 2
        window_map = {w.window_key: w for w in windows}
        assert window_map["1min_2024-01-15T10:30"].order_count == 1
        assert window_map["1min_2024-01-15T10:30"].total_revenue == 50.0
        assert window_map["1min_2024-01-15T10:31"].order_count == 1
        assert window_map["1min_2024-01-15T10:31"].total_revenue == 75.0

    def test_both_window_sizes_generated(self):
        """Events produce windows for both 1-minute and 5-minute sizes."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1, 5],
            dynamodb_resource=mock_resource,
        )

        events = [
            OrderRecord(
                order_id="ORD-001",
                total_value=100.0,
                timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC),
            )
        ]

        windows = aggregator.compute_aggregations(events)

        assert len(windows) == 2
        keys = {w.window_key for w in windows}
        assert "1min_2024-01-15T10:30" in keys
        assert "5min_2024-01-15T10:30" in keys

    def test_empty_window_metrics_average(self):
        """WindowMetrics with zero count returns 0 for average."""
        wm = WindowMetrics(
            window_key="test",
            window_size_minutes=1,
            window_start=datetime(2024, 1, 1, tzinfo=UTC),
            window_end=datetime(2024, 1, 1, 0, 1, tzinfo=UTC),
            order_count=0,
            total_revenue=0.0,
        )
        assert wm.average_order_value == 0.0


# --- Tests: DynamoDB Writes ---


class TestDynamoDBWrites:
    """Tests for DynamoDB metric persistence."""

    def test_writes_three_metric_types_per_window(self):
        """Each window produces three DynamoDB items."""
        mock_resource, _, mock_batch_writer = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        payload = _make_order_payload(timestamp="2024-01-15T10:30:00+00:00")
        record = _make_kinesis_record(payload)

        aggregator.process_batch([record])

        # 1 window * 3 metrics = 3 put_item calls
        assert mock_batch_writer.put_item.call_count == 3

    def test_dynamo_item_has_required_fields(self):
        """DynamoDB items contain all required fields."""
        mock_resource, _, mock_batch_writer = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        payload = _make_order_payload(total_value=150.0, timestamp="2024-01-15T10:30:00+00:00")
        record = _make_kinesis_record(payload)

        aggregator.process_batch([record])

        items_written = [call.kwargs["Item"] for call in mock_batch_writer.put_item.call_args_list]

        for item in items_written:
            assert "window_key" in item
            assert "metric_type" in item
            assert "value" in item
            assert "event_count" in item
            assert "window_start" in item
            assert "window_end" in item
            assert "ttl" in item

    def test_ttl_is_24_hours_from_now(self):
        """TTL value is approximately 24 hours in the future."""
        mock_resource, _, mock_batch_writer = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        payload = _make_order_payload(timestamp="2024-01-15T10:30:00+00:00")
        record = _make_kinesis_record(payload)

        before = int(time.time())
        aggregator.process_batch([record])
        after = int(time.time())

        item = mock_batch_writer.put_item.call_args_list[0].kwargs["Item"]
        ttl = item["ttl"]

        # TTL should be ~24 hours from now
        assert before + TTL_SECONDS <= ttl <= after + TTL_SECONDS

    def test_metric_types_are_correct(self):
        """Written metrics include order_count, total_revenue, average_order_value."""
        mock_resource, _, mock_batch_writer = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        payload = _make_order_payload(timestamp="2024-01-15T10:30:00+00:00")
        record = _make_kinesis_record(payload)

        aggregator.process_batch([record])

        metric_types = {
            call.kwargs["Item"]["metric_type"] for call in mock_batch_writer.put_item.call_args_list
        }
        assert metric_types == {"order_count", "total_revenue", "average_order_value"}

    def test_decimal_conversion_for_float_values(self):
        """Float values are converted to Decimal for DynamoDB compatibility."""
        mock_resource, _, mock_batch_writer = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        payload = _make_order_payload(total_value=123.456, timestamp="2024-01-15T10:30:00+00:00")
        record = _make_kinesis_record(payload)

        aggregator.process_batch([record])

        items_written = [call.kwargs["Item"] for call in mock_batch_writer.put_item.call_args_list]
        # Find the total_revenue item
        revenue_item = next(i for i in items_written if i["metric_type"] == "total_revenue")
        # Value should be a Decimal, not a raw float
        assert isinstance(revenue_item["value"], Decimal)
        assert revenue_item["value"] == Decimal("123.456")

    def test_integer_values_not_converted_to_decimal(self):
        """Integer values (like order_count) remain as int, not Decimal."""
        mock_resource, _, mock_batch_writer = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        payload = _make_order_payload(timestamp="2024-01-15T10:30:00+00:00")
        record = _make_kinesis_record(payload)

        aggregator.process_batch([record])

        items_written = [call.kwargs["Item"] for call in mock_batch_writer.put_item.call_args_list]
        count_item = next(i for i in items_written if i["metric_type"] == "order_count")
        # order_count is an int (1), should remain as int
        assert count_item["value"] == 1
        assert isinstance(count_item["value"], int)

    def test_multiple_windows_write_correct_item_count(self):
        """Events spanning multiple windows produce correct total DynamoDB items."""
        mock_resource, _, mock_batch_writer = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1, 5],
            dynamodb_resource=mock_resource,
        )

        # Two events in the same 5-min window but different 1-min windows
        records = [
            _make_kinesis_record(
                _make_order_payload(
                    order_id="ORD-001",
                    total_value=100.0,
                    timestamp="2024-01-15T10:30:00+00:00",
                )
            ),
            _make_kinesis_record(
                _make_order_payload(
                    order_id="ORD-002",
                    total_value=200.0,
                    timestamp="2024-01-15T10:31:30+00:00",
                )
            ),
        ]

        aggregator.process_batch(records)

        # 1-min windows: 10:30 and 10:31 = 2 windows
        # 5-min windows: both in 10:30 = 1 window
        # Total windows = 3, each with 3 metrics = 9 put_item calls
        assert mock_batch_writer.put_item.call_count == 9

    def test_dynamo_write_failure_propagates(self):
        """DynamoDB write failure raises to trigger Lambda retry."""
        mock_resource, mock_table, mock_batch_writer = _create_mock_dynamodb()
        mock_batch_writer.put_item.side_effect = Exception("DynamoDB throttled")

        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        payload = _make_order_payload(timestamp="2024-01-15T10:30:00+00:00")
        record = _make_kinesis_record(payload)

        with pytest.raises(Exception, match="DynamoDB throttled"):
            aggregator.process_batch([record])


# --- Tests: Poisoned Record Handling ---


class TestPoisonedRecordHandling:
    """Tests for graceful handling of malformed records."""

    def test_malformed_json_skipped(self):
        """Malformed JSON records are skipped without failing the batch."""
        mock_resource, _, mock_batch_writer = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        bad_record = {
            "kinesis": {
                "data": base64.b64encode(b"not json at all").decode("utf-8"),
                "sequenceNumber": "seq-bad",
                "partitionKey": "pk-bad",
            },
            "eventID": "evt-bad",
        }
        good_payload = _make_order_payload(timestamp="2024-01-15T10:30:00+00:00")
        good_record = _make_kinesis_record(good_payload)

        result = aggregator.process_batch([bad_record, good_record])

        assert result.records_processed == 1
        assert result.records_skipped == 1
        assert mock_batch_writer.put_item.call_count == 3  # 1 window * 3 metrics

    def test_missing_fields_skipped(self):
        """Records with missing required fields are skipped."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        incomplete_payload = {"order_id": "ORD-001"}  # missing total_value, timestamp
        record = _make_kinesis_record(incomplete_payload)

        result = aggregator.process_batch([record])

        assert result.records_processed == 0
        assert result.records_skipped == 1

    def test_all_poisoned_records_returns_empty_result(self):
        """Batch of all poisoned records returns empty aggregation."""
        mock_resource, _, mock_batch_writer = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        bad_records = [
            {
                "kinesis": {
                    "data": base64.b64encode(b"bad1").decode("utf-8"),
                    "sequenceNumber": "seq-1",
                    "partitionKey": "pk-1",
                },
                "eventID": "evt-1",
            },
            {
                "kinesis": {
                    "data": base64.b64encode(b"bad2").decode("utf-8"),
                    "sequenceNumber": "seq-2",
                    "partitionKey": "pk-2",
                },
                "eventID": "evt-2",
            },
        ]

        result = aggregator.process_batch(bad_records)

        assert result.records_processed == 0
        assert result.records_skipped == 2
        assert result.windows == []
        mock_batch_writer.put_item.assert_not_called()

    def test_poisoned_records_between_valid_records(self):
        """Poisoned records interspersed with valid ones don't affect aggregation."""
        mock_resource, _, _ = _create_mock_dynamodb()
        aggregator = StreamAggregator(
            metrics_table="test-metrics",
            window_sizes=[1],
            dynamodb_resource=mock_resource,
        )

        records = [
            _make_kinesis_record(
                _make_order_payload(
                    order_id="ORD-001",
                    total_value=100.0,
                    timestamp="2024-01-15T10:30:00+00:00",
                )
            ),
            {
                "kinesis": {
                    "data": base64.b64encode(b"poisoned").decode("utf-8"),
                    "sequenceNumber": "seq-bad",
                    "partitionKey": "pk-bad",
                },
                "eventID": "evt-bad",
            },
            _make_kinesis_record(
                _make_order_payload(
                    order_id="ORD-002",
                    total_value=200.0,
                    timestamp="2024-01-15T10:30:30+00:00",
                )
            ),
        ]

        result = aggregator.process_batch(records)

        assert result.records_processed == 2
        assert result.records_skipped == 1
        assert len(result.windows) == 1
        assert result.windows[0].order_count == 2
        assert result.windows[0].total_revenue == 300.0


# --- Tests: Lambda Handler ---


class TestLambdaHandler:
    """Tests for the Lambda handler entry point."""

    @patch("src.streaming.aggregator.boto3")
    def test_handler_processes_records(self, mock_boto3):
        """Handler processes Kinesis event and returns stats."""
        mock_resource = MagicMock()
        mock_table = MagicMock()
        mock_batch_writer = MagicMock()
        mock_batch_writer.__enter__ = MagicMock(return_value=mock_batch_writer)
        mock_batch_writer.__exit__ = MagicMock(return_value=False)
        mock_table.batch_writer.return_value = mock_batch_writer
        mock_resource.Table.return_value = mock_table
        mock_boto3.resource.return_value = mock_resource

        event = {
            "Records": [
                _make_kinesis_record(_make_order_payload(timestamp="2024-01-15T10:30:00+00:00"))
            ]
        }

        with patch.dict("os.environ", {"METRICS_TABLE": "test-table"}):
            result = handler(event, None)

        assert result["statusCode"] == 200
        assert result["body"]["records_processed"] == 1
        assert result["body"]["records_skipped"] == 0
        assert result["body"]["windows_aggregated"] > 0

    @patch("src.streaming.aggregator.boto3")
    def test_handler_empty_records(self, mock_boto3):
        """Handler handles empty Records list gracefully."""
        mock_resource = MagicMock()
        mock_table = MagicMock()
        mock_resource.Table.return_value = mock_table
        mock_boto3.resource.return_value = mock_resource

        event = {"Records": []}

        with patch.dict("os.environ", {"METRICS_TABLE": "test-table"}):
            result = handler(event, None)

        assert result["statusCode"] == 200
        assert result["body"]["records_processed"] == 0
