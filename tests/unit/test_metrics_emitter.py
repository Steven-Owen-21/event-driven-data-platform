"""Unit tests for the MetricsEmitter module.

Tests cover:
- Recording message processed/failed/duration metrics
- Metric dimensions (Service, EventType)
- Buffer and flush behaviour
- CloudWatch API format conversion
"""

from unittest.mock import MagicMock

import pytest

from src.consumers.metrics_emitter import MetricsEmitter


@pytest.fixture
def mock_cloudwatch():
    """Create a mock CloudWatch client."""
    return MagicMock()


@pytest.fixture
def emitter(mock_cloudwatch):
    """Create a MetricsEmitter with mock client."""
    return MetricsEmitter(
        namespace="EcommerceAnalytics/Consumers",
        service_name="order-consumer",
        cloudwatch_client=mock_cloudwatch,
    )


class TestRecordMetrics:
    """Tests for recording individual metrics."""

    def test_record_message_processed(self, emitter):
        """Should buffer a messages_processed count metric."""
        emitter.record_message_processed("order.placed")
        assert emitter.buffer_size == 1

    def test_record_message_failed(self, emitter):
        """Should buffer a messages_failed count metric."""
        emitter.record_message_failed("payment.processed")
        assert emitter.buffer_size == 1

    def test_record_processing_duration(self, emitter):
        """Should buffer a processing_duration milliseconds metric."""
        emitter.record_processing_duration("order.placed", 42.5)
        assert emitter.buffer_size == 1

    def test_multiple_records_accumulate(self, emitter):
        """Multiple recordings should accumulate in the buffer."""
        emitter.record_message_processed("order.placed")
        emitter.record_message_processed("order.placed")
        emitter.record_message_failed("order.placed")
        emitter.record_processing_duration("order.placed", 10.0)
        emitter.record_processing_duration("order.placed", 20.0)
        emitter.record_processing_duration("order.placed", 30.0)

        assert emitter.buffer_size == 6


class TestMetricDimensions:
    """Tests for metric dimension construction."""

    def test_processed_metric_has_correct_dimensions(self, emitter, mock_cloudwatch):
        """messages_processed should have Service and EventType dimensions."""
        emitter.record_message_processed("order.placed")
        emitter.flush()

        call_args = mock_cloudwatch.put_metric_data.call_args
        metric_data = call_args.kwargs["MetricData"]
        metric = metric_data[0]

        dimensions = metric["Dimensions"]
        dim_names = {d["Name"] for d in dimensions}
        assert "Service" in dim_names
        assert "EventType" in dim_names

        service_dim = next(d for d in dimensions if d["Name"] == "Service")
        event_dim = next(d for d in dimensions if d["Name"] == "EventType")
        assert service_dim["Value"] == "order-consumer"
        assert event_dim["Value"] == "order.placed"

    def test_failed_metric_has_event_type_dimension(self, emitter, mock_cloudwatch):
        """messages_failed should include the EventType dimension."""
        emitter.record_message_failed("payment.processed")
        emitter.flush()

        call_args = mock_cloudwatch.put_metric_data.call_args
        metric_data = call_args.kwargs["MetricData"]
        metric = metric_data[0]

        event_dim = next(d for d in metric["Dimensions"] if d["Name"] == "EventType")
        assert event_dim["Value"] == "payment.processed"


class TestFlush:
    """Tests for flush behaviour."""

    def test_flush_empty_buffer(self, emitter, mock_cloudwatch):
        """Flushing empty buffer should not call CloudWatch."""
        count = emitter.flush()
        assert count == 0
        mock_cloudwatch.put_metric_data.assert_not_called()

    def test_flush_sends_to_cloudwatch(self, emitter, mock_cloudwatch):
        """Flush should send buffered metrics to CloudWatch."""
        emitter.record_message_processed("order.placed")
        emitter.record_message_failed("order.placed")

        count = emitter.flush()

        assert count == 2
        mock_cloudwatch.put_metric_data.assert_called_once()
        call_args = mock_cloudwatch.put_metric_data.call_args
        assert call_args.kwargs["Namespace"] == "EcommerceAnalytics/Consumers"
        assert len(call_args.kwargs["MetricData"]) == 2

    def test_flush_clears_buffer(self, emitter, mock_cloudwatch):
        """Buffer should be empty after flush."""
        emitter.record_message_processed("order.placed")
        emitter.flush()

        assert emitter.buffer_size == 0

    def test_flush_batches_over_20_metrics(self, emitter, mock_cloudwatch):
        """CloudWatch PutMetricData supports max 20, should batch accordingly."""
        # Add 25 metrics
        for _i in range(25):
            emitter.record_message_processed("order.placed")

        count = emitter.flush()

        assert count == 25
        # Should be called twice: 20 + 5
        assert mock_cloudwatch.put_metric_data.call_count == 2

        first_call = mock_cloudwatch.put_metric_data.call_args_list[0]
        second_call = mock_cloudwatch.put_metric_data.call_args_list[1]
        assert len(first_call.kwargs["MetricData"]) == 20
        assert len(second_call.kwargs["MetricData"]) == 5


class TestCloudWatchFormat:
    """Tests for the CloudWatch PutMetricData format."""

    def test_processed_metric_format(self, emitter, mock_cloudwatch):
        """messages_processed should be formatted correctly for CloudWatch."""
        emitter.record_message_processed("order.placed")
        emitter.flush()

        metric = mock_cloudwatch.put_metric_data.call_args.kwargs["MetricData"][0]

        assert metric["MetricName"] == "messages_processed"
        assert metric["Value"] == 1.0
        assert metric["Unit"] == "Count"
        assert "Timestamp" in metric
        assert "Dimensions" in metric

    def test_failed_metric_format(self, emitter, mock_cloudwatch):
        """messages_failed should have Count unit."""
        emitter.record_message_failed("order.placed")
        emitter.flush()

        metric = mock_cloudwatch.put_metric_data.call_args.kwargs["MetricData"][0]

        assert metric["MetricName"] == "messages_failed"
        assert metric["Value"] == 1.0
        assert metric["Unit"] == "Count"

    def test_duration_metric_format(self, emitter, mock_cloudwatch):
        """processing_duration should have Milliseconds unit."""
        emitter.record_processing_duration("order.placed", 123.45)
        emitter.flush()

        metric = mock_cloudwatch.put_metric_data.call_args.kwargs["MetricData"][0]

        assert metric["MetricName"] == "processing_duration"
        assert metric["Value"] == 123.45
        assert metric["Unit"] == "Milliseconds"


class TestNamespaceConfiguration:
    """Tests for namespace and service name configuration."""

    def test_namespace_property(self, emitter):
        """Should expose the configured namespace."""
        assert emitter.namespace == "EcommerceAnalytics/Consumers"

    def test_custom_namespace(self, mock_cloudwatch):
        """Should use the provided namespace in CloudWatch calls."""
        emitter = MetricsEmitter(
            namespace="Custom/Namespace",
            service_name="custom-service",
            cloudwatch_client=mock_cloudwatch,
        )
        emitter.record_message_processed("test.event")
        emitter.flush()

        call_args = mock_cloudwatch.put_metric_data.call_args
        assert call_args.kwargs["Namespace"] == "Custom/Namespace"
