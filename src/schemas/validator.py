"""Schema validation module for event-driven data platform.

Provides JSON Schema validation for all domain event types using
the jsonschema library with Draft-07 support.
"""

import json
from dataclasses import dataclass, field
from pathlib import Path

from jsonschema import Draft7Validator


@dataclass
class ValidationResult:
    """Result of validating an event payload against its schema."""

    is_valid: bool
    errors: list[str] = field(default_factory=list)


class SchemaNotFoundError(Exception):
    """Raised when no schema is registered for the given event type."""


# Map EventType enum values to schema file names
_EVENT_TYPE_TO_SCHEMA_FILE: dict[str, str] = {
    "order.placed": "order_placed.json",
    "payment.processed": "payment_processed.json",
    "order.shipped": "order_shipped.json",
    "inventory.updated": "inventory_updated.json",
}


class SchemaValidator:
    """Validates event payloads against JSON Schema definitions.

    Loads all schema files from a directory at initialisation and provides
    validation against the appropriate schema based on event type.
    """

    def __init__(self, schema_dir: Path | None = None):
        """Load all schema files from the given directory.

        Args:
            schema_dir: Path to directory containing JSON Schema files.
                        Defaults to the directory containing this module.
        """
        if schema_dir is None:
            schema_dir = Path(__file__).parent

        self._schema_dir = schema_dir
        self._schemas: dict[str, dict] = {}
        self._validators: dict[str, Draft7Validator] = {}

        self._load_schemas()

    def _load_schemas(self) -> None:
        """Load and compile all JSON Schema files from the schema directory."""
        for event_type, filename in _EVENT_TYPE_TO_SCHEMA_FILE.items():
            schema_path = self._schema_dir / filename
            if schema_path.exists():
                with open(schema_path, encoding="utf-8-sig") as f:
                    schema = json.load(f)
                self._schemas[event_type] = schema
                self._validators[event_type] = Draft7Validator(schema)

    def validate(self, event_type: str, payload: dict) -> ValidationResult:
        """Validate a payload against the schema for the given event type.

        Args:
            event_type: The event type string (e.g. "order.placed").
            payload: The event payload dictionary to validate.

        Returns:
            ValidationResult with is_valid=True if the payload conforms,
            or is_valid=False with a list of human-readable error messages.

        Raises:
            SchemaNotFoundError: If no schema is registered for the event type.
        """
        if event_type not in self._validators:
            raise SchemaNotFoundError(f"No schema registered for event type: {event_type}")

        validator = self._validators[event_type]
        errors: list[str] = []

        for error in validator.iter_errors(payload):
            path = (
                ".".join(str(p) for p in error.absolute_path) if error.absolute_path else "(root)"
            )
            errors.append(f"{path}: {error.message}")

        return ValidationResult(is_valid=len(errors) == 0, errors=errors)

    def get_schema(self, event_type: str) -> dict:
        """Return the JSON Schema definition for an event type.

        Args:
            event_type: The event type string (e.g. "order.placed").

        Returns:
            The JSON Schema dictionary.

        Raises:
            SchemaNotFoundError: If no schema is registered for the event type.
        """
        if event_type not in self._schemas:
            raise SchemaNotFoundError(f"No schema registered for event type: {event_type}")

        return self._schemas[event_type]
