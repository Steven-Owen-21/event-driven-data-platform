"""Unit tests for the SchemaValidator class."""

import pytest

from src.schemas.validator import SchemaNotFoundError, SchemaValidator, ValidationResult


@pytest.fixture
def validator() -> SchemaValidator:
    """Create a SchemaValidator using the default schema directory."""
    return SchemaValidator()


class TestValidationResult:
    """Tests for the ValidationResult dataclass."""

    def test_valid_result_defaults(self):
        result = ValidationResult(is_valid=True)
        assert result.is_valid is True
        assert result.errors == []

    def test_invalid_result_with_errors(self):
        result = ValidationResult(is_valid=False, errors=["field missing"])
        assert result.is_valid is False
        assert result.errors == ["field missing"]


class TestSchemaValidatorInit:
    """Tests for SchemaValidator initialisation."""

    def test_loads_all_schemas(self, validator: SchemaValidator):
        expected_types = [
            "order.placed",
            "payment.processed",
            "order.shipped",
            "inventory.updated",
        ]
        for event_type in expected_types:
            schema = validator.get_schema(event_type)
            assert schema is not None
            assert "$schema" in schema

    def test_schema_not_found_raises_error(self, validator: SchemaValidator):
        with pytest.raises(SchemaNotFoundError):
            validator.get_schema("nonexistent.event")


class TestOrderPlacedValidation:
    """Tests for order.placed schema validation."""

    def _valid_order_placed(self) -> dict:
        return {
            "order_id": "ORD-ABCD1234",
            "customer_id": "CUS-WXYZ5678",
            "customer_tier": "gold",
            "items": [
                {
                    "product_id": "prod-001",
                    "product_name": "Widget",
                    "category": "electronics",
                    "quantity": 2,
                    "unit_price": 19.99,
                }
            ],
            "total_value": 39.98,
            "currency": "GBP",
            "timestamp": "2024-01-15T10:30:00Z",
            "source_region": "eu-west-1",
        }

    def test_valid_order_placed(self, validator: SchemaValidator):
        result = validator.validate("order.placed", self._valid_order_placed())
        assert result.is_valid is True
        assert result.errors == []

    def test_missing_required_field(self, validator: SchemaValidator):
        payload = self._valid_order_placed()
        del payload["order_id"]
        result = validator.validate("order.placed", payload)
        assert result.is_valid is False
        assert any("order_id" in e for e in result.errors)

    def test_invalid_order_id_pattern(self, validator: SchemaValidator):
        payload = self._valid_order_placed()
        payload["order_id"] = "INVALID-ID"
        result = validator.validate("order.placed", payload)
        assert result.is_valid is False

    def test_invalid_customer_tier(self, validator: SchemaValidator):
        payload = self._valid_order_placed()
        payload["customer_tier"] = "diamond"
        result = validator.validate("order.placed", payload)
        assert result.is_valid is False

    def test_empty_items_array(self, validator: SchemaValidator):
        payload = self._valid_order_placed()
        payload["items"] = []
        result = validator.validate("order.placed", payload)
        assert result.is_valid is False

    def test_total_value_below_minimum(self, validator: SchemaValidator):
        payload = self._valid_order_placed()
        payload["total_value"] = 0
        result = validator.validate("order.placed", payload)
        assert result.is_valid is False

    def test_invalid_currency(self, validator: SchemaValidator):
        payload = self._valid_order_placed()
        payload["currency"] = "JPY"
        result = validator.validate("order.placed", payload)
        assert result.is_valid is False

    def test_item_quantity_below_minimum(self, validator: SchemaValidator):
        payload = self._valid_order_placed()
        payload["items"][0]["quantity"] = 0
        result = validator.validate("order.placed", payload)
        assert result.is_valid is False

    def test_item_unit_price_below_minimum(self, validator: SchemaValidator):
        payload = self._valid_order_placed()
        payload["items"][0]["unit_price"] = 0
        result = validator.validate("order.placed", payload)
        assert result.is_valid is False


class TestPaymentProcessedValidation:
    """Tests for payment.processed schema validation."""

    def _valid_payment(self) -> dict:
        return {
            "payment_id": "PAY-ABCD1234",
            "order_id": "ORD-WXYZ5678",
            "amount": 99.99,
            "currency": "EUR",
            "payment_method": "credit_card",
            "status": "confirmed",
            "timestamp": "2024-01-15T10:31:00Z",
        }

    def test_valid_payment(self, validator: SchemaValidator):
        result = validator.validate("payment.processed", self._valid_payment())
        assert result.is_valid is True

    def test_invalid_payment_method(self, validator: SchemaValidator):
        payload = self._valid_payment()
        payload["payment_method"] = "bitcoin"
        result = validator.validate("payment.processed", payload)
        assert result.is_valid is False

    def test_invalid_status(self, validator: SchemaValidator):
        payload = self._valid_payment()
        payload["status"] = "pending"
        result = validator.validate("payment.processed", payload)
        assert result.is_valid is False

    def test_amount_below_minimum(self, validator: SchemaValidator):
        payload = self._valid_payment()
        payload["amount"] = 0
        result = validator.validate("payment.processed", payload)
        assert result.is_valid is False


class TestOrderShippedValidation:
    """Tests for order.shipped schema validation."""

    def _valid_shipment(self) -> dict:
        return {
            "shipment_id": "SHP-ABCD1234",
            "order_id": "ORD-WXYZ5678",
            "carrier": "Royal Mail",
            "tracking_number": "RM123456789GB",
            "estimated_delivery": "2024-01-18T12:00:00Z",
            "timestamp": "2024-01-15T14:00:00Z",
        }

    def test_valid_shipment(self, validator: SchemaValidator):
        result = validator.validate("order.shipped", self._valid_shipment())
        assert result.is_valid is True

    def test_invalid_shipment_id_pattern(self, validator: SchemaValidator):
        payload = self._valid_shipment()
        payload["shipment_id"] = "SHIP-123"
        result = validator.validate("order.shipped", payload)
        assert result.is_valid is False

    def test_missing_carrier(self, validator: SchemaValidator):
        payload = self._valid_shipment()
        del payload["carrier"]
        result = validator.validate("order.shipped", payload)
        assert result.is_valid is False


class TestInventoryUpdatedValidation:
    """Tests for inventory.updated schema validation."""

    def _valid_inventory(self) -> dict:
        return {
            "product_id": "PRD-ABCD1234",
            "warehouse_id": "WH-ABC123",
            "quantity_change": -5,
            "new_quantity": 95,
            "reason": "sale",
            "timestamp": "2024-01-15T10:35:00Z",
        }

    def test_valid_inventory(self, validator: SchemaValidator):
        result = validator.validate("inventory.updated", self._valid_inventory())
        assert result.is_valid is True

    def test_invalid_product_id_pattern(self, validator: SchemaValidator):
        payload = self._valid_inventory()
        payload["product_id"] = "PROD-123"
        result = validator.validate("inventory.updated", payload)
        assert result.is_valid is False

    def test_invalid_warehouse_id_pattern(self, validator: SchemaValidator):
        payload = self._valid_inventory()
        payload["warehouse_id"] = "WAREHOUSE-1"
        result = validator.validate("inventory.updated", payload)
        assert result.is_valid is False

    def test_negative_new_quantity(self, validator: SchemaValidator):
        payload = self._valid_inventory()
        payload["new_quantity"] = -1
        result = validator.validate("inventory.updated", payload)
        assert result.is_valid is False

    def test_invalid_reason(self, validator: SchemaValidator):
        payload = self._valid_inventory()
        payload["reason"] = "theft"
        result = validator.validate("inventory.updated", payload)
        assert result.is_valid is False

    def test_negative_quantity_change_is_valid(self, validator: SchemaValidator):
        """quantity_change can be negative (stock reduction)."""
        payload = self._valid_inventory()
        payload["quantity_change"] = -10
        result = validator.validate("inventory.updated", payload)
        assert result.is_valid is True


class TestValidateUnknownEventType:
    """Tests for validation with unknown event types."""

    def test_validate_raises_schema_not_found(self, validator: SchemaValidator):
        with pytest.raises(SchemaNotFoundError):
            validator.validate("unknown.event", {"foo": "bar"})
