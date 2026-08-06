"""Structured JSON logger for event consumers.

Emits JSON-formatted log entries with required fields for observability:
timestamp, level, request_id, event_type, order_id, and processing_duration_ms.
"""

import json
import logging
import sys
import time
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any


class StructuredLogger:
    """Emits structured JSON logs for Lambda event consumers.

    Each log entry includes the required fields specified in Requirement 3.3:
    - timestamp (ISO 8601)
    - level (INFO, WARNING, ERROR)
    - request_id (Lambda request ID or correlation ID)
    - event_type (domain event type being processed)
    - order_id (order identifier from the event, if available)
    - processing_duration_ms (time taken to process the message)

    Args:
        service_name: Name of the consumer service emitting logs.
        logger: Optional Python logger instance (created if not provided).
    """

    def __init__(self, service_name: str, logger: logging.Logger | None = None):
        self._service_name = service_name
        self._logger = logger or logging.getLogger(service_name)
        self._request_id: str = ""

        # Configure handler for JSON output if not already configured
        if not self._logger.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setFormatter(logging.Formatter("%(message)s"))
            self._logger.addHandler(handler)
            self._logger.setLevel(logging.DEBUG)

    @property
    def request_id(self) -> str:
        """Current request ID (Lambda AWS request ID)."""
        return self._request_id

    @request_id.setter
    def request_id(self, value: str) -> None:
        """Set the request ID for the current invocation."""
        self._request_id = value

    def _build_log_entry(
        self,
        level: str,
        message: str,
        event_type: str = "",
        order_id: str = "",
        processing_duration_ms: float | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        """Build a structured log entry with all required fields.

        Args:
            level: Log level string (INFO, WARNING, ERROR).
            message: Human-readable log message.
            event_type: Domain event type being processed.
            order_id: Order identifier from the event.
            processing_duration_ms: Processing time in milliseconds.
            **extra: Additional context fields to include.

        Returns:
            Dictionary representing the structured log entry.
        """
        entry: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": level,
            "request_id": self._request_id,
            "service": self._service_name,
            "event_type": event_type,
            "order_id": order_id,
            "processing_duration_ms": processing_duration_ms,
            "message": message,
        }

        # Add any extra context fields
        if extra:
            entry["context"] = extra

        return entry

    def _emit(self, entry: dict[str, Any]) -> None:
        """Emit a structured log entry as JSON.

        Args:
            entry: The structured log entry to emit.
        """
        level = entry.get("level", "INFO")
        json_str = json.dumps(entry, default=str)

        if level == "ERROR":
            self._logger.error(json_str)
        elif level == "WARNING":
            self._logger.warning(json_str)
        else:
            self._logger.info(json_str)

    def info(
        self,
        message: str,
        event_type: str = "",
        order_id: str = "",
        processing_duration_ms: float | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        """Emit an INFO-level structured log entry.

        Args:
            message: Human-readable log message.
            event_type: Domain event type being processed.
            order_id: Order identifier from the event.
            processing_duration_ms: Processing time in milliseconds.
            **extra: Additional context fields.

        Returns:
            The structured log entry that was emitted.
        """
        entry = self._build_log_entry(
            level="INFO",
            message=message,
            event_type=event_type,
            order_id=order_id,
            processing_duration_ms=processing_duration_ms,
            **extra,
        )
        self._emit(entry)
        return entry

    def warning(
        self,
        message: str,
        event_type: str = "",
        order_id: str = "",
        processing_duration_ms: float | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        """Emit a WARNING-level structured log entry.

        Args:
            message: Human-readable log message.
            event_type: Domain event type being processed.
            order_id: Order identifier from the event.
            processing_duration_ms: Processing time in milliseconds.
            **extra: Additional context fields.

        Returns:
            The structured log entry that was emitted.
        """
        entry = self._build_log_entry(
            level="WARNING",
            message=message,
            event_type=event_type,
            order_id=order_id,
            processing_duration_ms=processing_duration_ms,
            **extra,
        )
        self._emit(entry)
        return entry

    def error(
        self,
        message: str,
        event_type: str = "",
        order_id: str = "",
        processing_duration_ms: float | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        """Emit an ERROR-level structured log entry.

        Args:
            message: Human-readable log message.
            event_type: Domain event type being processed.
            order_id: Order identifier from the event.
            processing_duration_ms: Processing time in milliseconds.
            **extra: Additional context fields.

        Returns:
            The structured log entry that was emitted.
        """
        entry = self._build_log_entry(
            level="ERROR",
            message=message,
            event_type=event_type,
            order_id=order_id,
            processing_duration_ms=processing_duration_ms,
            **extra,
        )
        self._emit(entry)
        return entry

    @contextmanager
    def log_processing(
        self,
        event_type: str,
        order_id: str = "",
        message_id: str = "",
    ) -> Generator[dict[str, Any], None, None]:
        """Context manager that times message processing and logs the result.

        Yields a context dict that can be updated with additional info.
        On exit, emits a structured log with the processing duration.

        Args:
            event_type: Domain event type being processed.
            order_id: Order identifier from the event.
            message_id: SQS message ID for correlation.

        Yields:
            A mutable context dictionary for additional fields.

        Example:
            with logger.log_processing("order.placed", "ORD-123") as ctx:
                ctx["items_count"] = 5
                process_order(...)
        """
        context: dict[str, Any] = {
            "message_id": message_id,
        }
        start_time = time.perf_counter()

        try:
            yield context
        except Exception as exc:
            duration_ms = (time.perf_counter() - start_time) * 1000
            self.error(
                message=f"Processing failed: {type(exc).__name__}: {exc}",
                event_type=event_type,
                order_id=order_id,
                processing_duration_ms=round(duration_ms, 2),
                message_id=message_id,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
            raise
        else:
            duration_ms = (time.perf_counter() - start_time) * 1000
            self.info(
                message="Message processed successfully",
                event_type=event_type,
                order_id=order_id,
                processing_duration_ms=round(duration_ms, 2),
                message_id=message_id,
                **{k: v for k, v in context.items() if k != "message_id"},
            )
