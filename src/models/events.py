"""Domain event data models for the event-driven data platform.

Defines the core event types used across the e-commerce analytics system:
- OrderPlacedEvent
- PaymentProcessedEvent
- OrderShippedEvent
- InventoryUpdatedEvent
- OrderItem (nested within OrderPlacedEvent)
"""

from dataclasses import asdict, dataclass
from datetime import datetime
from enum import StrEnum


class EventType(StrEnum):
    """Event types routed through the EventBridge bus."""

    ORDER_PLACED = "order.placed"
    ORDER_SHIPPED = "order.shipped"
    PAYMENT_PROCESSED = "payment.processed"
    INVENTORY_UPDATED = "inventory.updated"


@dataclass
class OrderItem:
    """A line item within an order."""

    product_id: str
    product_name: str
    category: str
    quantity: int
    unit_price: float

    def to_dict(self) -> dict:
        """Serialise to a JSON-compatible dictionary."""
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> "OrderItem":
        """Deserialise from a dictionary."""
        return cls(
            product_id=data["product_id"],
            product_name=data["product_name"],
            category=data["category"],
            quantity=int(data["quantity"]),
            unit_price=float(data["unit_price"]),
        )


@dataclass
class OrderPlacedEvent:
    """Event emitted when a customer places an order."""

    order_id: str
    customer_id: str
    customer_tier: str  # bronze, silver, gold, platinum
    items: list[OrderItem]
    total_value: float  # GBP
    currency: str
    timestamp: datetime
    source_region: str

    def to_dict(self) -> dict:
        """Serialise to a JSON-compatible dictionary with ISO 8601 timestamps."""
        return {
            "order_id": self.order_id,
            "customer_id": self.customer_id,
            "customer_tier": self.customer_tier,
            "items": [item.to_dict() for item in self.items],
            "total_value": self.total_value,
            "currency": self.currency,
            "timestamp": self.timestamp.isoformat(),
            "source_region": self.source_region,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "OrderPlacedEvent":
        """Deserialise from a dictionary with ISO 8601 timestamp parsing."""
        return cls(
            order_id=data["order_id"],
            customer_id=data["customer_id"],
            customer_tier=data["customer_tier"],
            items=[OrderItem.from_dict(item) for item in data["items"]],
            total_value=float(data["total_value"]),
            currency=data["currency"],
            timestamp=datetime.fromisoformat(data["timestamp"]),
            source_region=data["source_region"],
        )


@dataclass
class PaymentProcessedEvent:
    """Event emitted when a payment is processed."""

    payment_id: str
    order_id: str
    amount: float
    currency: str
    payment_method: str
    status: str  # confirmed, failed, refunded
    timestamp: datetime

    def to_dict(self) -> dict:
        """Serialise to a JSON-compatible dictionary with ISO 8601 timestamps."""
        return {
            "payment_id": self.payment_id,
            "order_id": self.order_id,
            "amount": self.amount,
            "currency": self.currency,
            "payment_method": self.payment_method,
            "status": self.status,
            "timestamp": self.timestamp.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "PaymentProcessedEvent":
        """Deserialise from a dictionary with ISO 8601 timestamp parsing."""
        return cls(
            payment_id=data["payment_id"],
            order_id=data["order_id"],
            amount=float(data["amount"]),
            currency=data["currency"],
            payment_method=data["payment_method"],
            status=data["status"],
            timestamp=datetime.fromisoformat(data["timestamp"]),
        )


@dataclass
class OrderShippedEvent:
    """Event emitted when an order is shipped."""

    shipment_id: str
    order_id: str
    carrier: str
    tracking_number: str
    estimated_delivery: datetime
    timestamp: datetime

    def to_dict(self) -> dict:
        """Serialise to a JSON-compatible dictionary with ISO 8601 timestamps."""
        return {
            "shipment_id": self.shipment_id,
            "order_id": self.order_id,
            "carrier": self.carrier,
            "tracking_number": self.tracking_number,
            "estimated_delivery": self.estimated_delivery.isoformat(),
            "timestamp": self.timestamp.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "OrderShippedEvent":
        """Deserialise from a dictionary with ISO 8601 timestamp parsing."""
        return cls(
            shipment_id=data["shipment_id"],
            order_id=data["order_id"],
            carrier=data["carrier"],
            tracking_number=data["tracking_number"],
            estimated_delivery=datetime.fromisoformat(data["estimated_delivery"]),
            timestamp=datetime.fromisoformat(data["timestamp"]),
        )


@dataclass
class InventoryUpdatedEvent:
    """Event emitted when inventory levels change."""

    product_id: str
    warehouse_id: str
    quantity_change: int
    new_quantity: int
    reason: str  # sale, restock, adjustment, return
    timestamp: datetime

    def to_dict(self) -> dict:
        """Serialise to a JSON-compatible dictionary with ISO 8601 timestamps."""
        return {
            "product_id": self.product_id,
            "warehouse_id": self.warehouse_id,
            "quantity_change": self.quantity_change,
            "new_quantity": self.new_quantity,
            "reason": self.reason,
            "timestamp": self.timestamp.isoformat(),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "InventoryUpdatedEvent":
        """Deserialise from a dictionary with ISO 8601 timestamp parsing."""
        return cls(
            product_id=data["product_id"],
            warehouse_id=data["warehouse_id"],
            quantity_change=int(data["quantity_change"]),
            new_quantity=int(data["new_quantity"]),
            reason=data["reason"],
            timestamp=datetime.fromisoformat(data["timestamp"]),
        )
