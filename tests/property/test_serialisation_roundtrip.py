"""Property test for message serialisation round-trip.

Feature: event-driven-data-platform, Property 2: Message Serialisation Round-Trip

For any valid domain event, serialising the event to dict format and deserialising
it back produces an event equal to the original, preserving all fields, types, and
values without loss or corruption.

**Validates: Requirements 2.7**
"""

from datetime import datetime

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from src.models.envelope import EventBridgeEnvelope
from src.models.events import (
    InventoryUpdatedEvent,
    OrderItem,
    OrderPlacedEvent,
    OrderShippedEvent,
    PaymentProcessedEvent,
)

# --- Strategies ---

# Constrained text: non-empty, reasonable length
reasonable_text = st.text(min_size=1, max_size=50)

# Constrained floats: finite, positive, avoids serialisation edge cases
positive_float = st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False)

# Datetimes without fractional microseconds to avoid ISO 8601 round-trip issues
# Python's fromisoformat handles microseconds fine, but we avoid tzinfo complexity
reasonable_datetimes = st.datetimes(
    min_value=datetime(2000, 1, 1),
    max_value=datetime(2099, 12, 31),
)

# Valid customer tiers
customer_tiers = st.sampled_from(["bronze", "silver", "gold", "platinum"])

# Valid currencies
currencies = st.sampled_from(["GBP", "EUR", "USD"])

# Valid payment statuses
payment_statuses = st.sampled_from(["confirmed", "failed", "refunded"])

# Valid inventory reasons
inventory_reasons = st.sampled_from(["sale", "restock", "adjustment", "return"])

# OrderItem strategy
order_item_strategy = st.builds(
    OrderItem,
    product_id=reasonable_text,
    product_name=reasonable_text,
    category=reasonable_text,
    quantity=st.integers(min_value=1, max_value=10000),
    unit_price=positive_float,
)

# OrderPlacedEvent strategy
order_placed_strategy = st.builds(
    OrderPlacedEvent,
    order_id=reasonable_text,
    customer_id=reasonable_text,
    customer_tier=customer_tiers,
    items=st.lists(order_item_strategy, min_size=1, max_size=10),
    total_value=positive_float,
    currency=currencies,
    timestamp=reasonable_datetimes,
    source_region=reasonable_text,
)

# PaymentProcessedEvent strategy
payment_processed_strategy = st.builds(
    PaymentProcessedEvent,
    payment_id=reasonable_text,
    order_id=reasonable_text,
    amount=positive_float,
    currency=currencies,
    payment_method=reasonable_text,
    status=payment_statuses,
    timestamp=reasonable_datetimes,
)

# OrderShippedEvent strategy
order_shipped_strategy = st.builds(
    OrderShippedEvent,
    shipment_id=reasonable_text,
    order_id=reasonable_text,
    carrier=reasonable_text,
    tracking_number=reasonable_text,
    estimated_delivery=reasonable_datetimes,
    timestamp=reasonable_datetimes,
)

# InventoryUpdatedEvent strategy
inventory_updated_strategy = st.builds(
    InventoryUpdatedEvent,
    product_id=reasonable_text,
    warehouse_id=reasonable_text,
    quantity_change=st.integers(min_value=-10000, max_value=10000),
    new_quantity=st.integers(min_value=0, max_value=100000),
    reason=inventory_reasons,
    timestamp=reasonable_datetimes,
)

# EventBridgeEnvelope strategy
envelope_strategy = st.builds(
    EventBridgeEnvelope,
    source=reasonable_text,
    detail_type=reasonable_text,
    detail=st.fixed_dictionaries({"key": reasonable_text, "value": reasonable_text}),
    time=reasonable_datetimes,
    resources=st.lists(reasonable_text, min_size=0, max_size=5),
)


# --- Property Tests ---


@pytest.mark.property
@settings(max_examples=50)
@given(item=order_item_strategy)
def test_order_item_roundtrip(item: OrderItem) -> None:
    """OrderItem survives serialise→deserialise round-trip.

    **Validates: Requirements 2.7**
    """
    serialised = item.to_dict()
    deserialised = OrderItem.from_dict(serialised)
    assert deserialised == item


@pytest.mark.property
@settings(max_examples=50)
@given(event=order_placed_strategy)
def test_order_placed_event_roundtrip(event: OrderPlacedEvent) -> None:
    """OrderPlacedEvent survives serialise→deserialise round-trip.

    **Validates: Requirements 2.7**
    """
    serialised = event.to_dict()
    deserialised = OrderPlacedEvent.from_dict(serialised)
    assert deserialised == event


@pytest.mark.property
@settings(max_examples=50)
@given(event=payment_processed_strategy)
def test_payment_processed_event_roundtrip(event: PaymentProcessedEvent) -> None:
    """PaymentProcessedEvent survives serialise→deserialise round-trip.

    **Validates: Requirements 2.7**
    """
    serialised = event.to_dict()
    deserialised = PaymentProcessedEvent.from_dict(serialised)
    assert deserialised == event


@pytest.mark.property
@settings(max_examples=50)
@given(event=order_shipped_strategy)
def test_order_shipped_event_roundtrip(event: OrderShippedEvent) -> None:
    """OrderShippedEvent survives serialise→deserialise round-trip.

    **Validates: Requirements 2.7**
    """
    serialised = event.to_dict()
    deserialised = OrderShippedEvent.from_dict(serialised)
    assert deserialised == event


@pytest.mark.property
@settings(max_examples=50)
@given(event=inventory_updated_strategy)
def test_inventory_updated_event_roundtrip(event: InventoryUpdatedEvent) -> None:
    """InventoryUpdatedEvent survives serialise→deserialise round-trip.

    **Validates: Requirements 2.7**
    """
    serialised = event.to_dict()
    deserialised = InventoryUpdatedEvent.from_dict(serialised)
    assert deserialised == event


@pytest.mark.property
@settings(max_examples=50)
@given(envelope=envelope_strategy)
def test_eventbridge_envelope_roundtrip(envelope: EventBridgeEnvelope) -> None:
    """EventBridgeEnvelope survives serialise→deserialise round-trip.

    **Validates: Requirements 2.7**
    """
    serialised = envelope.to_dict()
    deserialised = EventBridgeEnvelope.from_dict(serialised)
    assert deserialised == envelope
