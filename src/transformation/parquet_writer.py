"""Transformation module for converting raw JSON events to Parquet format.

Provides the ParquetTransformer class which validates events against their
schema, converts valid events to Apache Parquet format, and writes them to
partitioned S3 paths following Hive-style partitioning:
    year=YYYY/month=MM/day=DD/event_type=TYPE/

Invalid events are written to an error prefix with validation details.
"""

import io
import json
import logging
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from src.schemas.validator import SchemaNotFoundError, SchemaValidator, ValidationResult

logger = logging.getLogger(__name__)


@dataclass
class TransformResult:
    """Result of transforming and writing event(s) to S3."""

    processed_count: int = 0
    failed_count: int = 0
    processed_keys: list[str] = field(default_factory=list)
    error_keys: list[str] = field(default_factory=list)
    errors: list[dict[str, Any]] = field(default_factory=list)


# Parquet schema for the flattened event data lake table
_PARQUET_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string()),
        pa.field("event_type", pa.string()),
        pa.field("order_id", pa.string()),
        pa.field("customer_id", pa.string()),
        pa.field("customer_tier", pa.string()),
        pa.field("total_value", pa.float64()),
        pa.field("currency", pa.string()),
        pa.field("item_count", pa.int32()),
        pa.field("source_region", pa.string()),
        pa.field("timestamp", pa.timestamp("us")),
        pa.field("year", pa.int32()),
        pa.field("month", pa.int32()),
        pa.field("day", pa.int32()),
    ]
)


def _extract_flattened_fields(event: dict[str, Any], event_type: str) -> dict[str, Any]:
    """Extract and flatten event fields into the data lake schema.

    Different event types have different source fields. We map them to
    the common Parquet schema columns, using None for fields that don't
    apply to a given event type.
    """
    timestamp_str = event.get("timestamp", "")
    try:
        ts = datetime.fromisoformat(timestamp_str)
    except (ValueError, TypeError):
        ts = datetime.now(UTC)

    # Ensure timezone-naive for consistent Parquet storage
    if ts.tzinfo is not None:
        ts = ts.replace(tzinfo=None)

    base = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "timestamp": ts,
        "year": ts.year,
        "month": ts.month,
        "day": ts.day,
    }

    if event_type == "order.placed":
        base.update(
            {
                "order_id": event.get("order_id", ""),
                "customer_id": event.get("customer_id", ""),
                "customer_tier": event.get("customer_tier", ""),
                "total_value": float(event.get("total_value", 0.0)),
                "currency": event.get("currency", ""),
                "item_count": len(event.get("items", [])),
                "source_region": event.get("source_region", ""),
            }
        )
    elif event_type == "payment.processed":
        base.update(
            {
                "order_id": event.get("order_id", ""),
                "customer_id": "",
                "customer_tier": "",
                "total_value": float(event.get("amount", 0.0)),
                "currency": event.get("currency", ""),
                "item_count": 0,
                "source_region": "",
            }
        )
    elif event_type == "order.shipped":
        base.update(
            {
                "order_id": event.get("order_id", ""),
                "customer_id": "",
                "customer_tier": "",
                "total_value": 0.0,
                "currency": "",
                "item_count": 0,
                "source_region": "",
            }
        )
    elif event_type == "inventory.updated":
        base.update(
            {
                "order_id": "",
                "customer_id": "",
                "customer_tier": "",
                "total_value": 0.0,
                "currency": "",
                "item_count": event.get("quantity_change", 0),
                "source_region": "",
            }
        )
    else:
        # Unknown event type fallback
        base.update(
            {
                "order_id": event.get("order_id", ""),
                "customer_id": event.get("customer_id", ""),
                "customer_tier": event.get("customer_tier", ""),
                "total_value": float(event.get("total_value", 0.0)),
                "currency": event.get("currency", ""),
                "item_count": 0,
                "source_region": event.get("source_region", ""),
            }
        )

    return base


def generate_partition_path(timestamp: datetime, event_type: str) -> str:
    """Generate a Hive-style partitioned S3 key path.

    Args:
        timestamp: Event timestamp used for date partitioning.
        event_type: The event type string (e.g. "order.placed").

    Returns:
        A path string like: year=2024/month=01/day=15/event_type=order.placed/
    """
    return (
        f"year={timestamp.year:04d}/"
        f"month={timestamp.month:02d}/"
        f"day={timestamp.day:02d}/"
        f"event_type={event_type}/"
    )


class ParquetTransformer:
    """Transforms raw JSON events into partitioned Parquet files on S3.

    Validates each event against its schema, converts valid events to
    Apache Parquet format, and writes to a partitioned S3 path. Invalid
    events are written to an error prefix with validation error details.
    """

    def __init__(
        self,
        output_bucket: str,
        error_prefix: str = "errors/",
        processed_prefix: str = "processed/",
        schema_validator: SchemaValidator | None = None,
        s3_client: Any | None = None,
    ):
        """Initialise the ParquetTransformer.

        Args:
            output_bucket: S3 bucket name for both processed and error output.
            error_prefix: S3 key prefix for invalid events.
            processed_prefix: S3 key prefix for processed Parquet files.
            schema_validator: SchemaValidator instance. Defaults to loading
                             schemas from the standard schemas directory.
            s3_client: boto3 S3 client. Defaults to creating a new client.
        """
        self._output_bucket = output_bucket
        self._error_prefix = error_prefix.rstrip("/") + "/"
        self._processed_prefix = processed_prefix.rstrip("/") + "/"
        self._schema_validator = schema_validator or SchemaValidator()
        self._s3_client = s3_client or boto3.client("s3")

    def transform_and_write(self, event: dict[str, Any], event_type: str) -> TransformResult:
        """Validate, convert to Parquet, and write a single event to S3.

        Args:
            event: The raw event payload dictionary.
            event_type: The event type string (e.g. "order.placed").

        Returns:
            TransformResult with counts and S3 keys of written files.
        """
        return self.transform_batch([{"payload": event, "event_type": event_type}])

    def transform_batch(self, events: list[dict[str, Any]]) -> TransformResult:
        """Validate, convert, and write a batch of events to S3.

        Each entry in the events list should be a dict with:
            - "payload": the raw event data dict
            - "event_type": the event type string

        Args:
            events: List of event dicts with payload and event_type.

        Returns:
            TransformResult summarising processed and failed counts.
        """
        result = TransformResult()
        valid_events: dict[str, list[dict[str, Any]]] = {}

        for event_entry in events:
            payload = event_entry.get("payload", event_entry)
            event_type = event_entry.get("event_type", "")

            validation = self._validate_event(payload, event_type)

            if validation.is_valid:
                flattened = _extract_flattened_fields(payload, event_type)
                # Group by partition path for efficient writes
                partition = generate_partition_path(flattened["timestamp"], event_type)
                if partition not in valid_events:
                    valid_events[partition] = []
                valid_events[partition].append(flattened)
                result.processed_count += 1
            else:
                error_key = self._write_error(payload, event_type, validation)
                result.failed_count += 1
                result.error_keys.append(error_key)
                result.errors.append(
                    {
                        "event_type": event_type,
                        "validation_errors": validation.errors,
                        "error_key": error_key,
                    }
                )

        # Write valid events as Parquet files grouped by partition
        for partition_path, records in valid_events.items():
            s3_key = self._write_parquet(records, partition_path)
            result.processed_keys.append(s3_key)

        return result

    def _validate_event(self, payload: dict[str, Any], event_type: str) -> ValidationResult:
        """Validate an event against its schema.

        Returns a ValidationResult. If the event type has no schema
        registered, returns invalid with an appropriate error message.
        """
        try:
            return self._schema_validator.validate(event_type, payload)
        except SchemaNotFoundError:
            return ValidationResult(
                is_valid=False,
                errors=[f"No schema found for event type: {event_type}"],
            )

    def _write_parquet(self, records: list[dict[str, Any]], partition_path: str) -> str:
        """Convert records to Parquet and write to S3.

        Args:
            records: List of flattened event dicts matching _PARQUET_SCHEMA.
            partition_path: The Hive-style partition path.

        Returns:
            The full S3 key where the Parquet file was written.
        """
        # Build columnar arrays
        arrays = []
        for schema_field in _PARQUET_SCHEMA:
            col_name = schema_field.name
            values = [record[col_name] for record in records]
            arrays.append(pa.array(values, type=schema_field.type))

        table = pa.table(
            {field.name: arr for field, arr in zip(_PARQUET_SCHEMA, arrays, strict=False)},
            schema=_PARQUET_SCHEMA,
        )

        # Write to an in-memory buffer
        buffer = io.BytesIO()
        pq.write_table(table, buffer)
        buffer.seek(0)

        # Generate a unique filename
        file_id = uuid.uuid4().hex[:12]
        s3_key = f"{self._processed_prefix}{partition_path}{file_id}.parquet"

        self._s3_client.put_object(
            Bucket=self._output_bucket,
            Key=s3_key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream",
        )

        logger.info(
            "Wrote Parquet file",
            extra={
                "s3_key": s3_key,
                "record_count": len(records),
                "bucket": self._output_bucket,
            },
        )

        return s3_key

    def _write_error(
        self,
        payload: dict[str, Any],
        event_type: str,
        validation: ValidationResult,
    ) -> str:
        """Write an invalid event to the error prefix with validation details.

        Args:
            payload: The original event payload that failed validation.
            event_type: The event type string.
            validation: The ValidationResult containing error details.

        Returns:
            The S3 key where the error record was written.
        """
        error_record = {
            "event_type": event_type,
            "payload": payload,
            "validation_errors": validation.errors,
            "error_timestamp": datetime.now(UTC).isoformat(),
        }

        file_id = uuid.uuid4().hex[:12]
        s3_key = f"{self._error_prefix}{event_type}/{file_id}.json"

        self._s3_client.put_object(
            Bucket=self._output_bucket,
            Key=s3_key,
            Body=json.dumps(error_record, default=str).encode("utf-8"),
            ContentType="application/json",
        )

        logger.warning(
            "Wrote invalid event to error prefix",
            extra={
                "s3_key": s3_key,
                "event_type": event_type,
                "validation_errors": validation.errors,
                "bucket": self._output_bucket,
            },
        )

        return s3_key
