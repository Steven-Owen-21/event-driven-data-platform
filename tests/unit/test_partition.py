"""Unit tests for the partition path generator.

Covers:
- Basic path generation
- Timezone normalisation (UTC, positive/negative offsets)
- Midnight boundaries
- Year transitions (Dec 31 → Jan 1)
- Leap days (Feb 29)
- Event type sanitisation (dots → underscores, invalid chars removed)
- Edge cases and error conditions
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from src.transformation.partition import generate_partition_path


class TestBasicPathGeneration:
    """Test basic partition path format."""

    def test_simple_event_naive_timestamp(self) -> None:
        """Naive timestamp treated as UTC, dots replaced with underscores."""
        ts = datetime(2024, 6, 15, 10, 30, 0)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=06/day=15/event_type=order_placed/"

    def test_path_has_no_leading_slash(self) -> None:
        """S3 key prefixes must not start with a slash."""
        ts = datetime(2024, 1, 1, 0, 0, 0)
        result = generate_partition_path(ts, "order.placed")
        assert not result.startswith("/")

    def test_path_ends_with_trailing_slash(self) -> None:
        """Partition path should end with a slash for S3 prefix usage."""
        ts = datetime(2024, 3, 20, 12, 0, 0)
        result = generate_partition_path(ts, "payment.processed")
        assert result.endswith("/")

    def test_month_and_day_zero_padded(self) -> None:
        """Month and day values are zero-padded to two digits."""
        ts = datetime(2024, 1, 5, 8, 0, 0)
        result = generate_partition_path(ts, "order.placed")
        assert "month=01" in result
        assert "day=05" in result

    def test_year_four_digits(self) -> None:
        """Year is always four digits."""
        ts = datetime(2024, 12, 31, 23, 59, 59)
        result = generate_partition_path(ts, "order.placed")
        assert "year=2024" in result


class TestTimezoneNormalisation:
    """Test timezone handling and UTC normalisation."""

    def test_utc_timezone_aware(self) -> None:
        """Explicit UTC timestamp used directly."""
        ts = datetime(2024, 6, 15, 10, 30, 0, tzinfo=UTC)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=06/day=15/event_type=order_placed/"

    def test_positive_offset_same_day(self) -> None:
        """Positive offset that doesn't change the UTC date."""
        # UTC+5: 15:00 local = 10:00 UTC, same day
        tz_plus5 = timezone(timedelta(hours=5))
        ts = datetime(2024, 6, 15, 15, 0, 0, tzinfo=tz_plus5)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=06/day=15/event_type=order_placed/"

    def test_positive_offset_crosses_day_backward(self) -> None:
        """Positive offset where UTC date is previous day."""
        # UTC+5: 03:00 local on June 15 = 22:00 UTC on June 14
        tz_plus5 = timezone(timedelta(hours=5))
        ts = datetime(2024, 6, 15, 3, 0, 0, tzinfo=tz_plus5)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=06/day=14/event_type=order_placed/"

    def test_negative_offset_crosses_day_forward(self) -> None:
        """Negative offset where UTC date is next day."""
        # UTC-5: 22:00 local on June 14 = 03:00 UTC on June 15
        tz_minus5 = timezone(timedelta(hours=-5))
        ts = datetime(2024, 6, 14, 22, 0, 0, tzinfo=tz_minus5)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=06/day=15/event_type=order_placed/"

    def test_utc_plus_1330_offset(self) -> None:
        """Non-standard half-hour offset (e.g. Nepal +5:45 style)."""
        # UTC+13:30 (hypothetical): 2024-01-01 02:00 local = 2023-12-31 12:30 UTC
        tz_plus1330 = timezone(timedelta(hours=13, minutes=30))
        ts = datetime(2024, 1, 1, 2, 0, 0, tzinfo=tz_plus1330)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2023/month=12/day=31/event_type=order_placed/"

    def test_naive_timestamp_assumed_utc(self) -> None:
        """A naive datetime without timezone info is assumed UTC."""
        ts = datetime(2024, 8, 20, 0, 0, 0)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=08/day=20/event_type=order_placed/"


class TestMidnightBoundaries:
    """Test behaviour at midnight UTC boundaries."""

    def test_exactly_midnight(self) -> None:
        """Midnight belongs to the new day."""
        ts = datetime(2024, 6, 15, 0, 0, 0, tzinfo=UTC)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=06/day=15/event_type=order_placed/"

    def test_one_second_before_midnight(self) -> None:
        """23:59:59 belongs to the current day."""
        ts = datetime(2024, 6, 14, 23, 59, 59, tzinfo=UTC)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=06/day=14/event_type=order_placed/"

    def test_one_microsecond_before_midnight(self) -> None:
        """Last microsecond of the day still belongs to that day."""
        ts = datetime(2024, 6, 14, 23, 59, 59, 999999, tzinfo=UTC)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=06/day=14/event_type=order_placed/"

    def test_midnight_with_timezone_offset(self) -> None:
        """Midnight local time in UTC+5 is 19:00 UTC previous day."""
        tz_plus5 = timezone(timedelta(hours=5))
        ts = datetime(2024, 6, 15, 0, 0, 0, tzinfo=tz_plus5)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=06/day=14/event_type=order_placed/"


class TestYearTransitions:
    """Test year boundary transitions (Dec 31 → Jan 1)."""

    def test_dec_31_stays_in_current_year(self) -> None:
        """Dec 31 UTC stays in the current year."""
        ts = datetime(2024, 12, 31, 23, 0, 0, tzinfo=UTC)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=12/day=31/event_type=order_placed/"

    def test_jan_1_in_new_year(self) -> None:
        """Jan 1 midnight UTC is in the new year."""
        ts = datetime(2025, 1, 1, 0, 0, 0, tzinfo=UTC)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2025/month=01/day=01/event_type=order_placed/"

    def test_timezone_offset_causes_year_rollback(self) -> None:
        """Positive timezone offset on Jan 1 local can produce Dec 31 UTC."""
        # UTC+12: Jan 1 at 05:00 local = Dec 31 at 17:00 UTC
        tz_plus12 = timezone(timedelta(hours=12))
        ts = datetime(2025, 1, 1, 5, 0, 0, tzinfo=tz_plus12)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=12/day=31/event_type=order_placed/"

    def test_negative_offset_causes_year_rollforward(self) -> None:
        """Negative timezone offset on Dec 31 local can produce Jan 1 UTC."""
        # UTC-5: Dec 31 at 22:00 local = Jan 1 at 03:00 UTC
        tz_minus5 = timezone(timedelta(hours=-5))
        ts = datetime(2024, 12, 31, 22, 0, 0, tzinfo=tz_minus5)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2025/month=01/day=01/event_type=order_placed/"


class TestLeapDays:
    """Test leap day (Feb 29) handling."""

    def test_leap_day_feb_29(self) -> None:
        """Feb 29 in a leap year produces valid path."""
        ts = datetime(2024, 2, 29, 12, 0, 0, tzinfo=UTC)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=02/day=29/event_type=order_placed/"

    def test_leap_day_midnight(self) -> None:
        """Midnight on Feb 29 in a leap year."""
        ts = datetime(2024, 2, 29, 0, 0, 0, tzinfo=UTC)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=02/day=29/event_type=order_placed/"

    def test_feb_28_to_mar_1_transition_leap_year(self) -> None:
        """End of Feb 28 in a leap year, just before Feb 29."""
        ts = datetime(2024, 2, 28, 23, 59, 59, tzinfo=UTC)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=02/day=28/event_type=order_placed/"

    def test_timezone_offset_feb_29_rolls_to_feb_28(self) -> None:
        """Positive offset on Feb 29 local time can produce Feb 28 UTC."""
        # UTC+10: Feb 29 at 05:00 local = Feb 28 at 19:00 UTC
        tz_plus10 = timezone(timedelta(hours=10))
        ts = datetime(2024, 2, 29, 5, 0, 0, tzinfo=tz_plus10)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=02/day=28/event_type=order_placed/"

    def test_timezone_offset_feb_28_rolls_to_feb_29(self) -> None:
        """Negative offset on Feb 28 local time can produce Feb 29 UTC."""
        # UTC-8: Feb 28 at 20:00 local = Feb 29 at 04:00 UTC
        tz_minus8 = timezone(timedelta(hours=-8))
        ts = datetime(2024, 2, 28, 20, 0, 0, tzinfo=tz_minus8)
        result = generate_partition_path(ts, "order.placed")
        assert result == "year=2024/month=02/day=29/event_type=order_placed/"


class TestEventTypeSanitisation:
    """Test event_type string sanitisation for S3 compatibility."""

    def test_dots_replaced_with_underscores(self) -> None:
        """Dots in event_type are replaced with underscores."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        result = generate_partition_path(ts, "order.placed")
        assert "event_type=order_placed/" in result

    def test_multiple_dots(self) -> None:
        """Multiple dots are all replaced."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        result = generate_partition_path(ts, "ecommerce.order.placed")
        assert "event_type=ecommerce_order_placed/" in result

    def test_no_dots_unchanged(self) -> None:
        """Event types without dots pass through with just sanitisation."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        result = generate_partition_path(ts, "order_placed")
        assert "event_type=order_placed/" in result

    def test_hyphens_preserved(self) -> None:
        """Hyphens are valid in S3 keys and preserved."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        result = generate_partition_path(ts, "order-placed")
        assert "event_type=order-placed/" in result

    def test_whitespace_stripped(self) -> None:
        """Leading/trailing whitespace is stripped."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        result = generate_partition_path(ts, "  order.placed  ")
        assert "event_type=order_placed/" in result

    def test_special_characters_removed(self) -> None:
        """Special characters not valid in S3 keys are removed."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        result = generate_partition_path(ts, "order@placed#v2!")
        assert "event_type=orderplacedv2/" in result

    def test_all_event_types_from_platform(self) -> None:
        """All platform event types produce valid paths."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        event_types = [
            "order.placed",
            "order.shipped",
            "payment.processed",
            "inventory.updated",
        ]
        for event_type in event_types:
            result = generate_partition_path(ts, event_type)
            assert "event_type=" in result
            assert result.endswith("/")
            assert not result.startswith("/")


class TestErrorConditions:
    """Test error handling for invalid inputs."""

    def test_empty_event_type_raises_error(self) -> None:
        """Empty string event_type raises ValueError."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        with pytest.raises(ValueError, match="must not be empty"):
            generate_partition_path(ts, "")

    def test_whitespace_only_event_type_raises_error(self) -> None:
        """Whitespace-only event_type raises ValueError."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        with pytest.raises(ValueError, match="must not be empty"):
            generate_partition_path(ts, "   ")

    def test_all_special_chars_event_type_raises_error(self) -> None:
        """Event type that sanitises to empty raises ValueError."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        with pytest.raises(ValueError, match="produces an empty string"):
            generate_partition_path(ts, "@@##!!")


class TestS3KeyValidity:
    """Test that generated paths are valid S3 key prefixes."""

    def test_no_double_slashes(self) -> None:
        """Path should not contain double slashes."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        result = generate_partition_path(ts, "order.placed")
        assert "//" not in result

    def test_only_valid_s3_characters(self) -> None:
        """All characters in path are valid for S3 keys."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        result = generate_partition_path(ts, "order.placed")
        # Valid S3 key characters we use: alphanumeric, /, =, _, -
        import re

        assert re.match(r"^[a-zA-Z0-9/=_\-]+$", result)

    def test_consistent_format_structure(self) -> None:
        """Path always has exactly 4 segments separated by /."""
        ts = datetime(2024, 6, 15, 12, 0, 0)
        result = generate_partition_path(ts, "order.placed")
        # Remove trailing slash, split by /
        segments = result.rstrip("/").split("/")
        assert len(segments) == 4
        assert segments[0].startswith("year=")
        assert segments[1].startswith("month=")
        assert segments[2].startswith("day=")
        assert segments[3].startswith("event_type=")
