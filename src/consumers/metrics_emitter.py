"""CloudWatch metrics emitter for event consumers.

Publishes custom CloudWatch metrics for consumer observability:
- messages_processed (per event type)
- messages_failed (per event type)
- processing_duration (per event type, in milliseconds)
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import boto3


@dataclass
class MetricDimension:
    """A CloudWatch metric dimension (name/value pair).

    Attributes:
        name: Dimension name (e.g. "EventType").
        value: Dimension value (e.g. "order.placed").
    """

    name: str
    value: str


@dataclass
class MetricData:
    """A single CloudWatch metric data point.

    Attributes:
        metric_name: Name of the metric.
        value: Numeric metric value.
        unit: CloudWatch unit (Count, Milliseconds, etc.).
        dimensions: List of metric dimensions.
        timestamp: When the metric was recorded.
    """

    metric_name: str
    value: float
    unit: str
    dimensions: list[MetricDimension] = field(default_factory=list)
    timestamp: datetime = field(default_factory=lambda: datetime.now(UTC))


class MetricsEmitter:
    """Publishes custom CloudWatch metrics for Lambda event consumers.

    Emits metrics per event type as specified in Requirement 3.4:
    - messages_processed: Count of successfully processed messages
    - messages_failed: Count of messages that failed processing
    - processing_duration: Processing time in milliseconds

    Metrics are batched and flushed together to minimise CloudWatch API calls.

    Args:
        namespace: CloudWatch metric namespace (e.g. "EcommerceAnalytics/Consumers").
        service_name: Name of the consumer service for the Service dimension.
        cloudwatch_client: Optional boto3 CloudWatch client (created if not provided).
    """

    def __init__(
        self,
        namespace: str,
        service_name: str,
        cloudwatch_client: Any | None = None,
    ):
        self._namespace = namespace
        self._service_name = service_name
        self._client = cloudwatch_client or boto3.client("cloudwatch")
        self._buffer: list[MetricData] = []

    @property
    def namespace(self) -> str:
        """The CloudWatch namespace for emitted metrics."""
        return self._namespace

    @property
    def buffer_size(self) -> int:
        """Number of metrics currently buffered."""
        return len(self._buffer)

    def record_message_processed(self, event_type: str) -> None:
        """Record a successfully processed message.

        Args:
            event_type: The domain event type that was processed.
        """
        self._buffer.append(
            MetricData(
                metric_name="messages_processed",
                value=1.0,
                unit="Count",
                dimensions=self._build_dimensions(event_type),
            )
        )

    def record_message_failed(self, event_type: str) -> None:
        """Record a message that failed processing.

        Args:
            event_type: The domain event type that failed.
        """
        self._buffer.append(
            MetricData(
                metric_name="messages_failed",
                value=1.0,
                unit="Count",
                dimensions=self._build_dimensions(event_type),
            )
        )

    def record_processing_duration(self, event_type: str, duration_ms: float) -> None:
        """Record the processing duration for a message.

        Args:
            event_type: The domain event type that was processed.
            duration_ms: Processing time in milliseconds.
        """
        self._buffer.append(
            MetricData(
                metric_name="processing_duration",
                value=duration_ms,
                unit="Milliseconds",
                dimensions=self._build_dimensions(event_type),
            )
        )

    def flush(self) -> int:
        """Flush all buffered metrics to CloudWatch.

        Sends metrics in batches of up to 20 (CloudWatch PutMetricData limit).

        Returns:
            Number of metrics flushed.
        """
        if not self._buffer:
            return 0

        total_flushed = 0
        # CloudWatch PutMetricData supports up to 20 metric data points per call
        max_batch_size = 20

        for chunk_start in range(0, len(self._buffer), max_batch_size):
            chunk = self._buffer[chunk_start : chunk_start + max_batch_size]
            metric_data = [self._to_cloudwatch_format(m) for m in chunk]

            self._client.put_metric_data(
                Namespace=self._namespace,
                MetricData=metric_data,
            )
            total_flushed += len(chunk)

        self._buffer.clear()
        return total_flushed

    def _build_dimensions(self, event_type: str) -> list[MetricDimension]:
        """Build standard dimensions for a metric.

        Args:
            event_type: The domain event type for the EventType dimension.

        Returns:
            List of MetricDimension with Service and EventType.
        """
        return [
            MetricDimension(name="Service", value=self._service_name),
            MetricDimension(name="EventType", value=event_type),
        ]

    def _to_cloudwatch_format(self, metric: MetricData) -> dict[str, Any]:
        """Convert a MetricData to CloudWatch PutMetricData format.

        Args:
            metric: The metric data point to convert.

        Returns:
            Dictionary matching CloudWatch PutMetricData API format.
        """
        return {
            "MetricName": metric.metric_name,
            "Dimensions": [{"Name": d.name, "Value": d.value} for d in metric.dimensions],
            "Timestamp": metric.timestamp,
            "Value": metric.value,
            "Unit": metric.unit,
        }
