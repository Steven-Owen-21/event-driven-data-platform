"""Unit tests for order routing logic.

Tests the pure routing function that determines whether an order
requires manual approval or proceeds to parallel processing based
on order value and customer tier thresholds.

Requirements: 4.4
"""

from __future__ import annotations

import pytest

from src.orchestration.routing import (
    DEFAULT_THRESHOLD,
    determine_route,
    get_threshold_for_tier,
)


class TestGetThresholdForTier:
    """Test tier-based threshold lookup."""

    def test_platinum_threshold(self) -> None:
        """Platinum customers get £1000 threshold."""
        assert get_threshold_for_tier("platinum") == 1000.00

    def test_gold_threshold(self) -> None:
        """Gold customers get £750 threshold."""
        assert get_threshold_for_tier("gold") == 750.00

    def test_silver_threshold(self) -> None:
        """Silver customers get the default £500 threshold."""
        assert get_threshold_for_tier("silver") == 500.00

    def test_bronze_threshold(self) -> None:
        """Bronze customers get the default £500 threshold."""
        assert get_threshold_for_tier("bronze") == 500.00

    def test_unknown_tier_uses_default(self) -> None:
        """Unknown tier falls back to the default threshold."""
        assert get_threshold_for_tier("vip") == DEFAULT_THRESHOLD

    def test_empty_string_tier_uses_default(self) -> None:
        """Empty string tier falls back to the default threshold."""
        assert get_threshold_for_tier("") == DEFAULT_THRESHOLD


class TestDetermineRouteParallel:
    """Test cases where orders should route to parallel processing."""

    def test_low_value_bronze_routes_parallel(self) -> None:
        """A low-value bronze order goes to parallel processing."""
        order = {"total_value": 100.00, "customer_tier": "bronze"}
        result = determine_route(order)
        assert result["route"] == "parallel"
        assert result["threshold_used"] == 500.00

    def test_exactly_at_threshold_routes_parallel(self) -> None:
        """An order exactly at £500 for bronze does NOT require approval."""
        order = {"total_value": 500.00, "customer_tier": "bronze"}
        result = determine_route(order)
        assert result["route"] == "parallel"

    def test_gold_at_threshold_routes_parallel(self) -> None:
        """A gold customer at exactly £750 routes to parallel."""
        order = {"total_value": 750.00, "customer_tier": "gold"}
        result = determine_route(order)
        assert result["route"] == "parallel"

    def test_platinum_at_threshold_routes_parallel(self) -> None:
        """A platinum customer at exactly £1000 routes to parallel."""
        order = {"total_value": 1000.00, "customer_tier": "platinum"}
        result = determine_route(order)
        assert result["route"] == "parallel"

    def test_platinum_high_value_below_threshold_routes_parallel(self) -> None:
        """Platinum customer with £999.99 routes to parallel."""
        order = {"total_value": 999.99, "customer_tier": "platinum"}
        result = determine_route(order)
        assert result["route"] == "parallel"

    def test_gold_value_below_threshold_routes_parallel(self) -> None:
        """Gold customer with £749.99 routes to parallel."""
        order = {"total_value": 749.99, "customer_tier": "gold"}
        result = determine_route(order)
        assert result["route"] == "parallel"


class TestDetermineRouteApproval:
    """Test cases where orders should route to approval."""

    def test_high_value_bronze_routes_approval(self) -> None:
        """A high-value bronze order goes to approval."""
        order = {"total_value": 501.00, "customer_tier": "bronze"}
        result = determine_route(order)
        assert result["route"] == "approval"
        assert result["threshold_used"] == 500.00

    def test_high_value_silver_routes_approval(self) -> None:
        """A high-value silver order goes to approval."""
        order = {"total_value": 600.00, "customer_tier": "silver"}
        result = determine_route(order)
        assert result["route"] == "approval"
        assert result["threshold_used"] == 500.00

    def test_gold_above_threshold_routes_approval(self) -> None:
        """Gold customer above £750 routes to approval."""
        order = {"total_value": 751.00, "customer_tier": "gold"}
        result = determine_route(order)
        assert result["route"] == "approval"
        assert result["threshold_used"] == 750.00

    def test_platinum_above_threshold_routes_approval(self) -> None:
        """Platinum customer above £1000 routes to approval."""
        order = {"total_value": 1001.00, "customer_tier": "platinum"}
        result = determine_route(order)
        assert result["route"] == "approval"
        assert result["threshold_used"] == 1000.00

    def test_very_high_value_routes_approval(self) -> None:
        """Very high value order always routes to approval."""
        order = {"total_value": 50000.00, "customer_tier": "platinum"}
        result = determine_route(order)
        assert result["route"] == "approval"


class TestDetermineRouteResponseStructure:
    """Test the structure of routing decision responses."""

    def test_response_has_route_field(self) -> None:
        """Response always contains 'route' field."""
        order = {"total_value": 100.00, "customer_tier": "bronze"}
        result = determine_route(order)
        assert "route" in result
        assert result["route"] in ("approval", "parallel")

    def test_response_has_reason_field(self) -> None:
        """Response always contains a human-readable 'reason'."""
        order = {"total_value": 100.00, "customer_tier": "bronze"}
        result = determine_route(order)
        assert "reason" in result
        assert isinstance(result["reason"], str)
        assert len(result["reason"]) > 0

    def test_response_has_threshold_used_field(self) -> None:
        """Response always contains 'threshold_used' field."""
        order = {"total_value": 100.00, "customer_tier": "bronze"}
        result = determine_route(order)
        assert "threshold_used" in result
        assert isinstance(result["threshold_used"], float)

    def test_approval_reason_mentions_exceeds(self) -> None:
        """Approval reason indicates the value exceeds the threshold."""
        order = {"total_value": 600.00, "customer_tier": "bronze"}
        result = determine_route(order)
        assert "exceeds" in result["reason"]

    def test_parallel_reason_mentions_within(self) -> None:
        """Parallel reason indicates the value is within the threshold."""
        order = {"total_value": 100.00, "customer_tier": "bronze"}
        result = determine_route(order)
        assert "within" in result["reason"]


class TestDetermineRouteTierNormalisation:
    """Test tier case-insensitivity and edge cases."""

    def test_uppercase_tier_normalised(self) -> None:
        """Uppercase tier is normalised for lookup."""
        order = {"total_value": 999.00, "customer_tier": "PLATINUM"}
        result = determine_route(order)
        assert result["route"] == "parallel"
        assert result["threshold_used"] == 1000.00

    def test_mixed_case_tier_normalised(self) -> None:
        """Mixed case tier is normalised for lookup."""
        order = {"total_value": 600.00, "customer_tier": "Gold"}
        result = determine_route(order)
        assert result["route"] == "parallel"
        assert result["threshold_used"] == 750.00

    def test_tier_with_whitespace_stripped(self) -> None:
        """Tier with extra whitespace is stripped."""
        order = {"total_value": 600.00, "customer_tier": "  gold  "}
        result = determine_route(order)
        assert result["route"] == "parallel"
        assert result["threshold_used"] == 750.00

    def test_unknown_tier_uses_default_threshold(self) -> None:
        """Unknown tier uses the default £500 threshold."""
        order = {"total_value": 501.00, "customer_tier": "diamond"}
        result = determine_route(order)
        assert result["route"] == "approval"
        assert result["threshold_used"] == DEFAULT_THRESHOLD

    def test_missing_tier_uses_default(self) -> None:
        """Missing customer_tier field uses the default threshold."""
        order = {"total_value": 501.00}
        result = determine_route(order)
        assert result["route"] == "approval"
        assert result["threshold_used"] == DEFAULT_THRESHOLD

    def test_non_string_tier_uses_default(self) -> None:
        """Non-string customer_tier uses the default threshold."""
        order = {"total_value": 501.00, "customer_tier": 123}
        result = determine_route(order)
        assert result["route"] == "approval"
        assert result["threshold_used"] == DEFAULT_THRESHOLD


class TestDetermineRouteErrorHandling:
    """Test error handling for invalid inputs."""

    def test_missing_total_value_raises_error(self) -> None:
        """Missing total_value raises ValueError."""
        order = {"customer_tier": "bronze"}
        with pytest.raises(ValueError, match="total_value"):
            determine_route(order)

    def test_none_total_value_raises_error(self) -> None:
        """None total_value raises ValueError."""
        order = {"total_value": None, "customer_tier": "bronze"}
        with pytest.raises(ValueError, match="total_value"):
            determine_route(order)

    def test_non_numeric_total_value_raises_error(self) -> None:
        """Non-numeric total_value raises ValueError."""
        order = {"total_value": "not-a-number", "customer_tier": "bronze"}
        with pytest.raises(ValueError, match="total_value must be a number"):
            determine_route(order)

    def test_string_numeric_total_value_accepted(self) -> None:
        """String that can be converted to float is accepted."""
        order = {"total_value": "250.50", "customer_tier": "bronze"}
        result = determine_route(order)
        assert result["route"] == "parallel"

    def test_integer_total_value_accepted(self) -> None:
        """Integer total_value is accepted (coerced to float)."""
        order = {"total_value": 600, "customer_tier": "silver"}
        result = determine_route(order)
        assert result["route"] == "approval"


class TestDetermineRouteBoundaryValues:
    """Test exact boundary values around thresholds."""

    def test_one_penny_above_bronze_threshold(self) -> None:
        """£500.01 for bronze triggers approval."""
        order = {"total_value": 500.01, "customer_tier": "bronze"}
        result = determine_route(order)
        assert result["route"] == "approval"

    def test_one_penny_below_gold_threshold(self) -> None:
        """£749.99 for gold routes to parallel."""
        order = {"total_value": 749.99, "customer_tier": "gold"}
        result = determine_route(order)
        assert result["route"] == "parallel"

    def test_one_penny_above_gold_threshold(self) -> None:
        """£750.01 for gold triggers approval."""
        order = {"total_value": 750.01, "customer_tier": "gold"}
        result = determine_route(order)
        assert result["route"] == "approval"

    def test_one_penny_above_platinum_threshold(self) -> None:
        """£1000.01 for platinum triggers approval."""
        order = {"total_value": 1000.01, "customer_tier": "platinum"}
        result = determine_route(order)
        assert result["route"] == "approval"

    def test_very_small_value(self) -> None:
        """Very small order always routes to parallel."""
        order = {"total_value": 0.01, "customer_tier": "bronze"}
        result = determine_route(order)
        assert result["route"] == "parallel"
