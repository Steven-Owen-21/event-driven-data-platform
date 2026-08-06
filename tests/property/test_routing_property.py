"""Property test for order routing correctness.

Feature: event-driven-data-platform, Property 5: Order Routing Correctness

For any valid order with a total_value and customer_tier combination, the
order-processing-workflow Choice state SHALL route orders with total_value
above the configured threshold (default £500) to the human approval gate,
and route all other orders directly to parallel processing, producing the
correct routing decision for all valid input combinations.

**Validates: Requirements 4.4, 4.10**
"""

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from src.orchestration.routing import (
    VALID_TIERS,
    determine_route,
    get_threshold_for_tier,
)

# Known customer tiers including an unknown tier to exercise the default path
customer_tiers = list(VALID_TIERS) + ["unknown"]


# --- Property Tests ---


@pytest.mark.property
@settings(max_examples=50)
@given(
    order_value=st.floats(min_value=0.01, max_value=1e9, allow_nan=False, allow_infinity=False),
    tier=st.sampled_from(customer_tiers),
)
def test_orders_above_threshold_route_to_approval(order_value: float, tier: str) -> None:
    """Orders with value ABOVE the tier threshold always route to approval.

    **Validates: Requirements 4.4, 4.10**
    """
    threshold = get_threshold_for_tier(tier)

    # Only test when order value is strictly above threshold
    if order_value <= threshold:
        return

    order = {"total_value": order_value, "customer_tier": tier}
    result = determine_route(order)

    assert result["route"] == "approval", (
        f"Order value £{order_value:.2f} for tier '{tier}' "
        f"(threshold £{threshold:.2f}) should route to 'approval', "
        f"got '{result['route']}'"
    )


@pytest.mark.property
@settings(max_examples=50)
@given(
    order_value=st.floats(min_value=0.01, max_value=1e9, allow_nan=False, allow_infinity=False),
    tier=st.sampled_from(customer_tiers),
)
def test_orders_at_or_below_threshold_route_to_parallel(order_value: float, tier: str) -> None:
    """Orders with value AT or BELOW the tier threshold always route to parallel.

    **Validates: Requirements 4.4, 4.10**
    """
    threshold = get_threshold_for_tier(tier)

    # Only test when order value is at or below threshold
    if order_value > threshold:
        return

    order = {"total_value": order_value, "customer_tier": tier}
    result = determine_route(order)

    assert result["route"] == "parallel", (
        f"Order value £{order_value:.2f} for tier '{tier}' "
        f"(threshold £{threshold:.2f}) should route to 'parallel', "
        f"got '{result['route']}'"
    )


@pytest.mark.property
@settings(max_examples=50)
@given(
    order_value=st.floats(min_value=0.01, max_value=1e9, allow_nan=False, allow_infinity=False),
    tier=st.sampled_from(customer_tiers),
)
def test_threshold_used_matches_tier_threshold(order_value: float, tier: str) -> None:
    """The threshold_used in the response always matches get_threshold_for_tier.

    **Validates: Requirements 4.4, 4.10**
    """
    expected_threshold = get_threshold_for_tier(tier)

    order = {"total_value": order_value, "customer_tier": tier}
    result = determine_route(order)

    assert result["threshold_used"] == expected_threshold, (
        f"For tier '{tier}', expected threshold_used={expected_threshold}, "
        f"got {result['threshold_used']}"
    )


@pytest.mark.property
@settings(max_examples=50)
@given(
    order_value=st.floats(min_value=0.01, max_value=1e9, allow_nan=False, allow_infinity=False),
    tier=st.sampled_from(customer_tiers),
)
def test_route_is_always_approval_or_parallel(order_value: float, tier: str) -> None:
    """The route is always one of exactly two values: 'approval' or 'parallel'.

    **Validates: Requirements 4.4, 4.10**
    """
    order = {"total_value": order_value, "customer_tier": tier}
    result = determine_route(order)

    assert result["route"] in {
        "approval",
        "parallel",
    }, f"Route must be 'approval' or 'parallel', got '{result['route']}'"
