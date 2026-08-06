"""Event consumer modules for SQS Lambda processing.

Provides base consumer with partial batch failure reporting,
structured JSON logging, and CloudWatch metrics emission.
"""

from src.consumers.base_consumer import BaseEventConsumer, BatchItemFailures, ProcessingResult
from src.consumers.metrics_emitter import MetricData, MetricDimension, MetricsEmitter
from src.consumers.structured_logger import StructuredLogger

__all__ = [
    "BaseEventConsumer",
    "BatchItemFailures",
    "ProcessingResult",
    "MetricsEmitter",
    "MetricData",
    "MetricDimension",
    "StructuredLogger",
]
