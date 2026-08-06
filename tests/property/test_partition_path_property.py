"""Property test for partition path generation.

Feature: event-driven-data-platform, Property 7: Partition Path Generation

For any valid timestamp (including edge cases: midnight boundaries, year transitions,
leap days, different timezones) and for any valid event_type string, the partition
path generator SHALL produce a path matching the pattern
`year=YYYY/month=MM/day=DD/event_type=TYPE/` with valid numeric values and no
invalid S3 key characters.

**Validates: Requirements 5.8**
"""

import re
from datetime import UTC, datetime, timedelta, timezone

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from src.models.events import EventType
from src.transformation.partition import generate_partition_path

# --- Constants ---

# Valid S3 key characters relevant to partition paths:
# Alphanumeric, forward slash, underscore, hyphen, equals sign, dot
# Our paths should only contain: digits, letters, underscore, hyphen, equals, forward slash
VALID_PATH_CHARS_PATTERN = re.compile(r"^[a-zA-Z0-9_\-=/]+$")

# Full partition path pattern
PARTITION_PATH_PATTERN = re.compile(
    r"^year=(\d{4})/month=(\d{2})/day=(\d{2})/event_type=([a-zA-Z0-9_\-]+)/$"
)

# Characters that are invalid in S3 keys (control characters, etc.)
INVALID_S3_CHARS = {chr(c) for c in range(32)} | {
    chr(127),
    "\\",
    "{",
    "}",
    "^",
    "`",
    "[",
    "]",
    "~",
    "#",
    "|",
    "%",
}


# --- Strategies ---

# Timezone strategy: mix of None (naive), UTC, and random fixed offsets
timezone_strategy = st.one_of(
    st.none(),
    st.just(UTC),
    st.integers(min_value=-12, max_value=14).map(lambda h: timezone(timedelta(hours=h))),
)


@st.composite
def aware_datetimes(draw: st.DrawFn) -> datetime:
    """Generate datetimes with random timezone info (or naive)."""
    dt = draw(
        st.datetimes(
            min_value=datetime(1, 1, 1),
            max_value=datetime(9999, 12, 31, 23, 59, 59),
        )
    )
    tz = draw(timezone_strategy)
    if tz is not None:
        dt = dt.replace(tzinfo=tz)
    return dt


# --- Property Tests ---


@pytest.mark.property
@settings(max_examples=50)
@given(
    timestamp=aware_datetimes(),
    event_type=st.sampled_from(EventType),
)
def test_partition_path_matches_expected_pattern(
    timestamp: datetime,
    event_type: EventType,
) -> None:
    """Partition path always matches year=YYYY/month=MM/day=DD/event_type=TYPE/ pattern.

    For any valid timestamp and event_type, the generated path must conform to the
    Hive-style partitioning format with valid numeric segments.

    **Validates: Requirements 5.8**
    """
    path = generate_partition_path(timestamp, event_type.value)

    # Must match the full pattern
    match = PARTITION_PATH_PATTERN.match(path)
    assert match is not None, (
        f"Path '{path}' does not match expected pattern "
        f"year=YYYY/month=MM/day=DD/event_type=TYPE/"
    )

    # Extract and validate numeric ranges
    year = int(match.group(1))
    month = int(match.group(2))
    day = int(match.group(3))

    assert 1 <= year <= 9999, f"Year {year} out of valid range"
    assert 1 <= month <= 12, f"Month {month} out of valid range 01-12"
    assert 1 <= day <= 31, f"Day {day} out of valid range 01-31"


@pytest.mark.property
@settings(max_examples=50)
@given(
    timestamp=aware_datetimes(),
    event_type=st.sampled_from(EventType),
)
def test_partition_path_no_leading_slash_has_trailing_slash(
    timestamp: datetime,
    event_type: EventType,
) -> None:
    """Partition path never starts with a slash and always ends with one.

    S3 keys should not have a leading slash (it creates an empty prefix),
    but must end with a trailing slash to represent a directory partition.

    **Validates: Requirements 5.8**
    """
    path = generate_partition_path(timestamp, event_type.value)

    assert not path.startswith("/"), f"Path '{path}' has a leading slash"
    assert path.endswith("/"), f"Path '{path}' missing trailing slash"


@pytest.mark.property
@settings(max_examples=50)
@given(
    timestamp=aware_datetimes(),
    event_type=st.sampled_from(EventType),
)
def test_partition_path_no_invalid_s3_characters(
    timestamp: datetime,
    event_type: EventType,
) -> None:
    """Partition path contains no invalid S3 key characters.

    S3 keys must not contain control characters, backslash, or other
    problematic characters that could cause issues with key-based operations.

    **Validates: Requirements 5.8**
    """
    path = generate_partition_path(timestamp, event_type.value)

    # Check no invalid characters are present
    invalid_found = [c for c in path if c in INVALID_S3_CHARS]
    assert not invalid_found, f"Path '{path}' contains invalid S3 key characters: {invalid_found}"

    # Additionally verify only expected characters appear
    assert VALID_PATH_CHARS_PATTERN.match(path), f"Path '{path}' contains unexpected characters"


@pytest.mark.property
@settings(max_examples=50)
@given(
    timestamp=aware_datetimes(),
    event_type=st.sampled_from(EventType),
)
def test_partition_path_deterministic(
    timestamp: datetime,
    event_type: EventType,
) -> None:
    """Same inputs always produce the same partition path.

    The function must be deterministic: calling it multiple times with identical
    arguments must always return the same result.

    **Validates: Requirements 5.8**
    """
    path1 = generate_partition_path(timestamp, event_type.value)
    path2 = generate_partition_path(timestamp, event_type.value)

    assert path1 == path2, (
        f"Non-deterministic output: '{path1}' != '{path2}' "
        f"for timestamp={timestamp}, event_type={event_type.value}"
    )


@pytest.mark.property
@settings(max_examples=50)
@given(
    timestamp=aware_datetimes(),
    event_type=st.sampled_from(EventType),
)
def test_partition_path_date_values_match_utc_timestamp(
    timestamp: datetime,
    event_type: EventType,
) -> None:
    """Partition path date components correspond to the UTC representation.

    When the timestamp is timezone-aware, it should be normalised to UTC before
    extracting year/month/day. Naive timestamps are assumed UTC.

    **Validates: Requirements 5.8**
    """
    path = generate_partition_path(timestamp, event_type.value)

    # Compute expected UTC time
    utc_dt = timestamp.astimezone(UTC) if timestamp.tzinfo is not None else timestamp

    match = PARTITION_PATH_PATTERN.match(path)
    assert match is not None

    year = int(match.group(1))
    month = int(match.group(2))
    day = int(match.group(3))

    assert year == utc_dt.year, f"Year mismatch: got {year}, expected {utc_dt.year}"
    assert month == utc_dt.month, f"Month mismatch: got {month}, expected {utc_dt.month}"
    assert day == utc_dt.day, f"Day mismatch: got {day}, expected {utc_dt.day}"
