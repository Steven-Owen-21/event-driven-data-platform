"""Partition path generator for S3 data lake storage.

Generates S3 key prefixes in Hive-style partitioning format:
    year=YYYY/month=MM/day=DD/event_type=TYPE/

Handles timezone normalisation, midnight boundaries, year transitions,
leap days, and S3 key character sanitisation.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime


def generate_partition_path(timestamp: datetime, event_type: str) -> str:
    """Generate a partitioned S3 key prefix from a timestamp and event type.

    Args:
        timestamp: The event timestamp. If timezone-aware, it is normalised to
            UTC. If naive (no tzinfo), it is assumed to already be in UTC.
        event_type: The event type string (e.g. "order.placed"). Dots are
            replaced with underscores for S3 key compatibility.

    Returns:
        A valid S3 key prefix in the format:
            year=YYYY/month=MM/day=DD/event_type=TYPE/

    Raises:
        ValueError: If event_type is empty or contains only whitespace,
            or if the sanitised event_type would be empty.
    """
    # Normalise timestamp to UTC
    utc_timestamp = _normalise_to_utc(timestamp)

    # Sanitise event_type for S3 key compatibility
    sanitised_type = _sanitise_event_type(event_type)

    # Build the partition path
    year = utc_timestamp.year
    month = utc_timestamp.month
    day = utc_timestamp.day

    return f"year={year:04d}/month={month:02d}/day={day:02d}/event_type={sanitised_type}/"


def _normalise_to_utc(timestamp: datetime) -> datetime:
    """Normalise a datetime to UTC.

    If the datetime is timezone-aware, convert it to UTC.
    If naive, assume it is already UTC.
    """
    if timestamp.tzinfo is not None:
        return timestamp.astimezone(UTC)
    return timestamp


def _sanitise_event_type(event_type: str) -> str:
    """Sanitise an event type string for use in S3 key paths.

    - Strips leading/trailing whitespace
    - Replaces dots with underscores
    - Removes characters that are not alphanumeric, underscores, or hyphens

    Raises:
        ValueError: If the result is empty.
    """
    if not event_type or not event_type.strip():
        raise ValueError("event_type must not be empty or whitespace-only")

    # Strip whitespace
    sanitised = event_type.strip()

    # Replace dots with underscores
    sanitised = sanitised.replace(".", "_")

    # Remove any characters that aren't valid in S3 key segments
    # Keep: alphanumeric, underscores, hyphens
    sanitised = re.sub(r"[^a-zA-Z0-9_\-]", "", sanitised)

    if not sanitised:
        raise ValueError(f"event_type '{event_type}' produces an empty string after sanitisation")

    return sanitised
