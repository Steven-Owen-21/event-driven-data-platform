"""EventBridge event envelope model.

Wraps domain events in the standard EventBridge envelope structure
for publishing and consuming from the ecommerce-analytics event bus.
"""

from dataclasses import dataclass
from datetime import datetime


@dataclass
class EventBridgeEnvelope:
    """Standard envelope wrapping domain events for EventBridge transport.

    Attributes:
        source: Event source identifier (e.g. "ecommerce.orders", "ecommerce.payments")
        detail_type: The event type value (e.g. "order.placed")
        detail: Serialised domain event as a dictionary
        time: Timestamp of the event
        resources: List of AWS resource ARNs related to this event
    """

    source: str
    detail_type: str
    detail: dict
    time: datetime
    resources: list[str]

    def to_dict(self) -> dict:
        """Serialise to a JSON-compatible dictionary with ISO 8601 timestamps."""
        return {
            "source": self.source,
            "detail_type": self.detail_type,
            "detail": self.detail,
            "time": self.time.isoformat(),
            "resources": self.resources,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "EventBridgeEnvelope":
        """Deserialise from a dictionary with ISO 8601 timestamp parsing."""
        return cls(
            source=data["source"],
            detail_type=data["detail_type"],
            detail=data["detail"],
            time=datetime.fromisoformat(data["time"]),
            resources=list(data["resources"]),
        )
