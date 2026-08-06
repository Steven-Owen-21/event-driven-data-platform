"""Kinesis stream processor for real-time order event aggregation.

Computes tumbling window aggregations (1 minute and 5 minutes) over order events
consumed from a Kinesis Data Stream. Writes aggregated metrics to DynamoDB with
24-hour TTL for real-time dashboard consumption.

Handles poisoned records (malformed JSON, missing fields) by logging details,
skipping the record, and continuing to process the remainder of the batch.

Requirements: 7.3, 7.4, 7.5
"""

import base64
import json
import logging
import os
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import boto3

logger = logging.getLogger(__name__)
logger.setLevel(logging.DEBUG)


# Window sizes in minutes
WINDOW_SIZES = [1, 5]

# TTL duration in seconds (24 hours)
TTL_SECONDS = 24 * 60 * 60


@dataclass
class OrderRecord:
    """Parsed order record from a Kinesis event."""

    order_id: str
    total_value: float
    timestamp: datetime


@dataclass
class WindowMetrics:
    """Aggregated metrics for a single tumbling window."""

    window_key: str
    window_size_minutes: int
    window_start: datetime
    window_end: datetime
    order_count: int = 0
    total_revenue: float = 0.0

    @property
    def average_order_value(self) -> float:
        """Calculate average order value for the window."""
        if self.order_count == 0:
            return 0.0
        return self.total_revenue / self.order_count


@dataclass
class AggregationResult:
    """Result of processing a batch of Kinesis records."""

    windows: list[WindowMetrics] = field(default_factory=list)
    records_processed: int = 0
    records_skipped: int = 0


class StreamAggregator:
    """Real-time aggregation engine for Kinesis order event streams.

    Computes tumbling window aggregations over order events and writes
    results to DynamoDB. Handles poisoned records gracefully.

    Args:
        metrics_table: DynamoDB table name for writing aggregated metrics.
        window_sizes: List of window sizes in minutes (default: [1, 5]).
        dynamodb_resource: Optional boto3 DynamoDB resource (for testing).
    """

    def __init__(
        self,
        metrics_table: str,
        window_sizes: list[int] | None = None,
        dynamodb_resource: Any = None,
    ):
        self._metrics_table = metrics_table
        self._window_sizes = window_sizes or WINDOW_SIZES
        self._dynamodb = dynamodb_resource or boto3.resource("dynamodb")
        self._table = self._dynamodb.Table(self._metrics_table)

    def process_batch(self, records: list[dict[str, Any]]) -> AggregationResult:
        """Process a batch of Kinesis records and write aggregations to DynamoDB.

        Parses each record, assigns to tumbling windows, computes aggregations,
        and writes metrics to DynamoDB. Poisoned records are logged and skipped.

        Args:
            records: List of Kinesis record dicts (base64 encoded data).

        Returns:
            AggregationResult with window metrics and processing stats.
        """
        result = AggregationResult()
        parsed_records: list[OrderRecord] = []

        # Phase 1: Parse records, skip poisoned ones
        for record in records:
            try:
                parsed = self._parse_kinesis_record(record)
                parsed_records.append(parsed)
                result.records_processed += 1
            except (json.JSONDecodeError, KeyError, ValueError, TypeError) as exc:
                result.records_skipped += 1
                self._log_poisoned_record(record, exc)
                continue

        if not parsed_records:
            return result

        # Phase 2: Assign records to windows and compute aggregations
        result.windows = self.compute_aggregations(parsed_records)

        # Phase 3: Write aggregated metrics to DynamoDB
        self._write_metrics(result.windows)

        return result

    def compute_aggregations(self, events: list[OrderRecord]) -> list[WindowMetrics]:
        """Calculate count, total_revenue, avg_order_value per tumbling window.

        Assigns each event to the appropriate tumbling window based on its
        timestamp and computes aggregated metrics.

        Args:
            events: List of parsed OrderRecord objects.

        Returns:
            List of WindowMetrics for all active windows.
        """
        # Group events by window key for each window size
        windows: dict[str, WindowMetrics] = {}

        for event in events:
            for window_size in self._window_sizes:
                window_key, window_start, window_end = self._assign_window(
                    event.timestamp, window_size
                )

                if window_key not in windows:
                    windows[window_key] = WindowMetrics(
                        window_key=window_key,
                        window_size_minutes=window_size,
                        window_start=window_start,
                        window_end=window_end,
                    )

                windows[window_key].order_count += 1
                windows[window_key].total_revenue += event.total_value

        return list(windows.values())

    def _parse_kinesis_record(self, record: dict[str, Any]) -> OrderRecord:
        """Parse a single Kinesis record into an OrderRecord.

        Args:
            record: Kinesis record dict with base64-encoded 'data' field.

        Returns:
            Parsed OrderRecord.

        Raises:
            json.JSONDecodeError: If data is not valid JSON.
            KeyError: If required fields are missing.
            ValueError: If field values are invalid.
        """
        # Decode base64 data from Kinesis record
        raw_data = record["kinesis"]["data"]
        decoded = base64.b64decode(raw_data).decode("utf-8")
        payload = json.loads(decoded)

        # Extract required fields
        order_id = payload["order_id"]
        total_value = float(payload["total_value"])
        timestamp_str = payload["timestamp"]

        # Parse timestamp - handle both ISO format and epoch
        if isinstance(timestamp_str, (int, float)):
            timestamp = datetime.fromtimestamp(timestamp_str, tz=UTC)
        else:
            timestamp = datetime.fromisoformat(timestamp_str)
            # Ensure timezone-aware
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=UTC)

        return OrderRecord(
            order_id=order_id,
            total_value=total_value,
            timestamp=timestamp,
        )

    def _assign_window(
        self, timestamp: datetime, window_size_minutes: int
    ) -> tuple[str, datetime, datetime]:
        """Assign a timestamp to its tumbling window.

        Args:
            timestamp: Event timestamp.
            window_size_minutes: Window size in minutes.

        Returns:
            Tuple of (window_key, window_start, window_end).
        """
        # Truncate to window boundary
        window_seconds = window_size_minutes * 60
        epoch_seconds = int(timestamp.timestamp())
        window_start_epoch = (epoch_seconds // window_seconds) * window_seconds

        window_start = datetime.fromtimestamp(window_start_epoch, tz=UTC)
        window_end = datetime.fromtimestamp(window_start_epoch + window_seconds, tz=UTC)

        # Format: "{window_size}min_{ISO start time}"
        window_key = f"{window_size_minutes}min_{window_start.strftime('%Y-%m-%dT%H:%M')}"

        return window_key, window_start, window_end

    def _write_metrics(self, windows: list[WindowMetrics]) -> None:
        """Write aggregated window metrics to DynamoDB.

        Writes three metric types per window: order_count, total_revenue,
        and average_order_value. Each item has a 24-hour TTL.

        Args:
            windows: List of computed WindowMetrics to persist.
        """
        now_epoch = int(time.time())
        ttl_value = now_epoch + TTL_SECONDS

        with self._table.batch_writer() as batch:
            for window in windows:
                metrics = {
                    "order_count": window.order_count,
                    "total_revenue": window.total_revenue,
                    "average_order_value": window.average_order_value,
                }

                for metric_type, value in metrics.items():
                    item = {
                        "window_key": window.window_key,
                        "metric_type": metric_type,
                        "value": self._to_decimal_safe(value),
                        "event_count": window.order_count,
                        "window_start": window.window_start.isoformat(),
                        "window_end": window.window_end.isoformat(),
                        "ttl": ttl_value,
                    }
                    batch.put_item(Item=item)

    def _to_decimal_safe(self, value: float | int) -> Any:
        """Convert a float to a DynamoDB-safe numeric representation.

        DynamoDB doesn't support Python floats directly via boto3 resource;
        we use str-based Decimal conversion for precision.

        Args:
            value: Numeric value to convert.

        Returns:
            Value suitable for DynamoDB storage.
        """
        from decimal import Decimal

        if isinstance(value, int):
            return value
        return Decimal(str(round(value, 4)))

    def _log_poisoned_record(self, record: dict[str, Any], error: Exception) -> None:
        """Log details of a poisoned record that failed parsing.

        Args:
            record: The raw Kinesis record that failed.
            error: The exception that was raised during parsing.
        """
        # Extract what we can for logging without re-raising
        sequence_number = record.get("kinesis", {}).get("sequenceNumber", "unknown")
        partition_key = record.get("kinesis", {}).get("partitionKey", "unknown")
        event_id = record.get("eventID", "unknown")

        # Attempt to get raw data for debugging (truncated)
        raw_data = record.get("kinesis", {}).get("data", "")
        try:
            decoded_preview = base64.b64decode(raw_data).decode("utf-8")[:200]
        except Exception:
            decoded_preview = "<unable to decode>"

        logger.error(
            "Poisoned record skipped",
            extra={
                "event_id": event_id,
                "sequence_number": sequence_number,
                "partition_key": partition_key,
                "error_type": type(error).__name__,
                "error_message": str(error),
                "data_preview": decoded_preview,
            },
        )


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Lambda handler entry point for Kinesis stream processing.

    Processes a batch of Kinesis records, computing tumbling window
    aggregations and writing results to DynamoDB.

    Args:
        event: Kinesis event containing Records list.
        context: Lambda context object.

    Returns:
        Response dict with processing statistics.
    """
    metrics_table = os.environ.get("METRICS_TABLE", "realtime-metrics")

    aggregator = StreamAggregator(metrics_table=metrics_table)

    records = event.get("Records", [])
    logger.info(f"Processing batch of {len(records)} Kinesis records")

    result = aggregator.process_batch(records)

    logger.info(
        f"Batch complete: {result.records_processed} processed, "
        f"{result.records_skipped} skipped, "
        f"{len(result.windows)} windows aggregated"
    )

    return {
        "statusCode": 200,
        "body": {
            "records_processed": result.records_processed,
            "records_skipped": result.records_skipped,
            "windows_aggregated": len(result.windows),
        },
    }
