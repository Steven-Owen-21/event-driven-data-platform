"""Order routing logic for Step Functions orchestration.

Determines whether an order requires manual approval or proceeds
directly to parallel processing, based on order value and customer tier.

This is a pure function (no side effects, no AWS calls) used by the
Choice state in the order-processing-workflow.

Requirements: 4.4
"""

from typing import Any

# Default threshold in GBP
DEFAULT_THRESHOLD: float = 500.00

# Customer tier threshold overrides (higher tiers get higher thresholds)
TIER_THRESHOLDS: dict[str, float] = {
    "platinum": 1000.00,
    "gold": 750.00,
    "silver": 500.00,
    "bronze": 500.00,
}

VALID_TIERS: set[str] = {"bronze", "silver", "gold", "platinum"}


def get_threshold_for_tier(customer_tier: str) -> float:
    """Return the routing threshold for a given customer tier.

    Args:
        customer_tier: The customer's loyalty tier.

    Returns:
        The value threshold in GBP above which orders require approval.
    """
    return TIER_THRESHOLDS.get(customer_tier, DEFAULT_THRESHOLD)


def determine_route(order: dict[str, Any]) -> dict[str, Any]:
    """Determine the routing decision for an order.

    Applies tier-aware threshold logic:
    - Platinum customers: orders above £1000 require approval
    - Gold customers: orders above £750 require approval
    - Silver/Bronze customers: orders above £500 require approval
    - Unknown tiers: default £500 threshold applies

    Orders at or below the threshold proceed directly to parallel
    processing (inventory reservation + payment capture).

    Args:
        order: Order dictionary containing at minimum:
            - total_value (float): Order value in GBP
            - customer_tier (str): Customer loyalty tier

    Returns:
        Routing decision dictionary with:
            - route: "approval" or "parallel"
            - reason: Human-readable explanation
            - threshold_used: The threshold value applied

    Raises:
        ValueError: If total_value is missing or not a valid number.
    """
    total_value = order.get("total_value")
    if total_value is None:
        raise ValueError("Order must include 'total_value'")

    try:
        total_value = float(total_value)
    except (TypeError, ValueError):
        raise ValueError(
            f"total_value must be a number, got: {type(order.get('total_value')).__name__}"
        )

    customer_tier = order.get("customer_tier", "")
    if not isinstance(customer_tier, str):
        customer_tier = ""

    # Normalise tier to lowercase for lookup
    tier_normalised = customer_tier.lower().strip()
    threshold = get_threshold_for_tier(tier_normalised)

    if total_value > threshold:
        return {
            "route": "approval",
            "reason": (
                f"Order value £{total_value:.2f} exceeds "
                f"£{threshold:.2f} threshold for {tier_normalised or 'unknown'} tier"
            ),
            "threshold_used": threshold,
        }

    return {
        "route": "parallel",
        "reason": (
            f"Order value £{total_value:.2f} is within "
            f"£{threshold:.2f} threshold for {tier_normalised or 'unknown'} tier"
        ),
        "threshold_used": threshold,
    }
