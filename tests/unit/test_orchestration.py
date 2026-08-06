"""Unit tests for Step Functions orchestration task Lambdas.

Tests all 5 orchestration Lambdas: validation, enrichment, payment,
inventory, and notification. Covers validation logic, enrichment data
attachment, retry-compatible error responses, and observability event
publishing.

Requirements: 4.2, 4.3, 4.9
"""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest

from src.orchestration.enrichment import (
    CUSTOMER_TIER_METADATA,
    DEFAULT_CATEGORY_CLASSIFICATION,
    DEFAULT_REGION_METADATA,
    OrderEnrichmentError,
    enrich_customer_tier,
    enrich_item_categories,
    enrich_region,
)
from src.orchestration.enrichment import (
    handler as enrichment_handler,
)
from src.orchestration.inventory import (
    InventoryReservationError,
    reserve_inventory,
)
from src.orchestration.inventory import (
    handler as inventory_handler,
)
from src.orchestration.notification import (
    NotificationError,
    build_notification_payload,
    send_notification,
)
from src.orchestration.notification import (
    handler as notification_handler,
)
from src.orchestration.payment import (
    PaymentCaptureError,
    capture_payment,
)
from src.orchestration.payment import (
    handler as payment_handler,
)
from src.orchestration.validation import (
    OrderValidationError,
    validate_order,
)
from src.orchestration.validation import (
    handler as validation_handler,
)

# ---------------------------------------------------------------------------
# Fixtures and helpers
# ---------------------------------------------------------------------------


def _valid_order() -> dict:
    """Return a minimal valid order for testing."""
    return {
        "order_id": "ORD-12345678",
        "customer_id": "CUS-ABCDEFGH",
        "customer_tier": "gold",
        "items": [
            {
                "product_id": "PROD-001",
                "product_name": "Widget",
                "category": "electronics",
                "quantity": 2,
                "unit_price": 29.99,
            }
        ],
        "total_value": 59.98,
        "currency": "GBP",
        "timestamp": "2024-01-15T10:30:00Z",
        "source_region": "uk-south",
    }


def _mock_eventbridge_client() -> MagicMock:
    """Return a mock boto3 EventBridge client."""
    client = MagicMock()
    client.put_events.return_value = {"FailedEntryCount": 0, "Entries": []}
    return client


# ===========================================================================
# 1. Validation Lambda Tests
# ===========================================================================


class TestValidateOrder:
    """Test the validate_order pure function."""

    def test_valid_order_passes(self) -> None:
        """A fully valid order returns no errors."""
        errors = validate_order(_valid_order())
        assert errors == []

    def test_missing_required_fields_detected(self) -> None:
        """Missing required fields are reported."""
        order = {
            "items": [
                {
                    "product_id": "P1",
                    "product_name": "X",
                    "category": "food",
                    "quantity": 1,
                    "unit_price": 5.0,
                }
            ]
        }
        errors = validate_order(order)
        assert any("Missing required fields" in e for e in errors)

    def test_invalid_customer_tier_rejected(self) -> None:
        """Invalid customer_tier is reported."""
        order = _valid_order()
        order["customer_tier"] = "diamond"
        errors = validate_order(order)
        assert any("customer_tier" in e for e in errors)

    def test_invalid_currency_rejected(self) -> None:
        """Invalid currency is reported."""
        order = _valid_order()
        order["currency"] = "JPY"
        errors = validate_order(order)
        assert any("currency" in e for e in errors)

    def test_negative_total_value_rejected(self) -> None:
        """Negative total_value is reported."""
        order = _valid_order()
        order["total_value"] = -10.0
        errors = validate_order(order)
        assert any("total_value" in e for e in errors)

    def test_zero_total_value_rejected(self) -> None:
        """Zero total_value is reported."""
        order = _valid_order()
        order["total_value"] = 0
        errors = validate_order(order)
        assert any("total_value" in e for e in errors)

    def test_empty_items_list_rejected(self) -> None:
        """Empty items list is reported."""
        order = _valid_order()
        order["items"] = []
        errors = validate_order(order)
        assert any("at least one item" in e for e in errors)

    def test_item_missing_fields_detected(self) -> None:
        """Item missing required fields is reported."""
        order = _valid_order()
        order["items"] = [{"product_id": "P1"}]
        errors = validate_order(order)
        assert any("missing fields" in e for e in errors)

    def test_item_negative_quantity_rejected(self) -> None:
        """Item with negative quantity is reported."""
        order = _valid_order()
        order["items"][0]["quantity"] = -1
        errors = validate_order(order)
        assert any("quantity" in e for e in errors)

    def test_item_negative_unit_price_rejected(self) -> None:
        """Item with negative unit_price is reported."""
        order = _valid_order()
        order["items"][0]["unit_price"] = -5.0
        errors = validate_order(order)
        assert any("unit_price" in e for e in errors)


class TestValidationHandler:
    """Test the validation Lambda handler with mocked EventBridge."""

    @patch("src.orchestration.validation.boto3.client")
    def test_valid_order_returns_validated_state(self, mock_boto: MagicMock) -> None:
        """Valid order returns enriched state with validation metadata."""
        mock_boto.return_value = _mock_eventbridge_client()
        event = {"order": _valid_order()}

        result = validation_handler(event)

        assert result["order"] == _valid_order()
        assert result["validation"]["status"] == "valid"
        assert "validated_at" in result["validation"]

    @patch("src.orchestration.validation.boto3.client")
    def test_invalid_order_raises_validation_error(self, mock_boto: MagicMock) -> None:
        """Invalid order raises OrderValidationError with errors list."""
        mock_boto.return_value = _mock_eventbridge_client()
        order = _valid_order()
        order["customer_tier"] = "invalid"
        event = {"order": order}

        with pytest.raises(OrderValidationError) as exc_info:
            validation_handler(event)

        assert exc_info.value.order_id == "ORD-12345678"
        assert len(exc_info.value.errors) > 0

    @patch("src.orchestration.validation.boto3.client")
    def test_success_publishes_observability_event(self, mock_boto: MagicMock) -> None:
        """Successful validation publishes success event to EventBridge."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        event = {"order": _valid_order()}

        validation_handler(event)

        mock_client.put_events.assert_called()
        call_args = mock_client.put_events.call_args
        (
            call_args[1]["Entries"][0]
            if "Entries" in call_args[1]
            else call_args[0][0]["Entries"][0] if call_args[0] else call_args[1]["Entries"][0]
        )
        # Access via kwargs
        entries = call_args.kwargs.get("Entries") or call_args[1].get("Entries")
        assert entries is not None
        assert entries[0]["DetailType"] == "order.validation.succeeded"

    @patch("src.orchestration.validation.boto3.client")
    def test_failure_publishes_failed_event(self, mock_boto: MagicMock) -> None:
        """Failed validation publishes failure event to EventBridge."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        order = _valid_order()
        order["currency"] = "INVALID"
        event = {"order": order}

        with pytest.raises(OrderValidationError):
            validation_handler(event)

        mock_client.put_events.assert_called()
        entries = mock_client.put_events.call_args.kwargs.get("Entries")
        assert entries is not None
        assert entries[0]["DetailType"] == "order.validation.failed"

    @patch("src.orchestration.validation.boto3.client")
    def test_handler_extracts_order_from_event_root(self, mock_boto: MagicMock) -> None:
        """Handler falls back to using event as order if 'order' key missing."""
        mock_boto.return_value = _mock_eventbridge_client()
        order = _valid_order()

        result = validation_handler(order)

        assert result["order"] == order
        assert result["validation"]["status"] == "valid"


# ===========================================================================
# 2. Enrichment Lambda Tests
# ===========================================================================


class TestEnrichCustomerTier:
    """Test customer tier metadata enrichment."""

    def test_gold_tier_metadata(self) -> None:
        """Gold tier returns correct discount and priority."""
        metadata = enrich_customer_tier("gold")
        assert metadata["discount_percentage"] == 10
        assert metadata["priority"] == "high"
        assert metadata["support_level"] == "premium"

    def test_platinum_tier_metadata(self) -> None:
        """Platinum tier returns correct metadata."""
        metadata = enrich_customer_tier("platinum")
        assert metadata["discount_percentage"] == 15
        assert metadata["priority"] == "critical"
        assert metadata["free_shipping_threshold"] == 0.0

    def test_bronze_tier_metadata(self) -> None:
        """Bronze tier returns correct metadata."""
        metadata = enrich_customer_tier("bronze")
        assert metadata["discount_percentage"] == 0
        assert metadata["priority"] == "standard"

    def test_case_insensitive_lookup(self) -> None:
        """Tier lookup is case insensitive."""
        metadata = enrich_customer_tier("GOLD")
        assert metadata["discount_percentage"] == 10

    def test_unknown_tier_defaults_to_bronze(self) -> None:
        """Unknown tier falls back to bronze metadata."""
        metadata = enrich_customer_tier("diamond")
        assert metadata == CUSTOMER_TIER_METADATA["bronze"]


class TestEnrichItemCategories:
    """Test product category classification enrichment."""

    def test_electronics_classified_correctly(self) -> None:
        """Electronics items get technology department, high margin."""
        items = [{"product_id": "P1", "category": "electronics"}]
        enriched = enrich_item_categories(items)
        assert enriched[0]["classification"]["department"] == "technology"
        assert enriched[0]["classification"]["margin_band"] == "high"

    def test_food_classified_correctly(self) -> None:
        """Food items get grocery department, low margin."""
        items = [{"product_id": "P1", "category": "food"}]
        enriched = enrich_item_categories(items)
        assert enriched[0]["classification"]["department"] == "grocery"
        assert enriched[0]["classification"]["margin_band"] == "low"

    def test_unknown_category_gets_defaults(self) -> None:
        """Unknown category gets default classification."""
        items = [{"product_id": "P1", "category": "unknown_category"}]
        enriched = enrich_item_categories(items)
        assert enriched[0]["classification"] == DEFAULT_CATEGORY_CLASSIFICATION

    def test_multiple_items_all_enriched(self) -> None:
        """All items in list are enriched."""
        items = [
            {"product_id": "P1", "category": "electronics"},
            {"product_id": "P2", "category": "clothing"},
            {"product_id": "P3", "category": "books"},
        ]
        enriched = enrich_item_categories(items)
        assert len(enriched) == 3
        assert enriched[1]["classification"]["department"] == "fashion"
        assert enriched[2]["classification"]["department"] == "media"

    def test_original_item_fields_preserved(self) -> None:
        """Original item fields are preserved after enrichment."""
        items = [
            {
                "product_id": "P1",
                "product_name": "Widget",
                "category": "electronics",
                "quantity": 2,
                "unit_price": 9.99,
            }
        ]
        enriched = enrich_item_categories(items)
        assert enriched[0]["product_id"] == "P1"
        assert enriched[0]["product_name"] == "Widget"
        assert enriched[0]["quantity"] == 2


class TestEnrichRegion:
    """Test region metadata enrichment."""

    def test_uk_south_region_metadata(self) -> None:
        """uk-south returns London warehouse."""
        metadata = enrich_region("uk-south")
        assert metadata["warehouse"] == "london-dc1"
        assert metadata["shipping_zone"] == "domestic"
        assert metadata["vat_rate"] == 0.20

    def test_eu_west_region_metadata(self) -> None:
        """eu-west returns Dublin warehouse with international shipping."""
        metadata = enrich_region("eu-west")
        assert metadata["warehouse"] == "dublin-dc1"
        assert metadata["shipping_zone"] == "international"

    def test_us_east_region_zero_vat(self) -> None:
        """us-east has 0% VAT."""
        metadata = enrich_region("us-east")
        assert metadata["vat_rate"] == 0.0

    def test_unknown_region_gets_defaults(self) -> None:
        """Unknown region returns default metadata."""
        metadata = enrich_region("ap-southeast")
        assert metadata == DEFAULT_REGION_METADATA

    def test_case_insensitive_region_lookup(self) -> None:
        """Region lookup is case insensitive."""
        metadata = enrich_region("UK-SOUTH")
        assert metadata["warehouse"] == "london-dc1"


class TestEnrichmentHandler:
    """Test the enrichment Lambda handler."""

    @patch("src.orchestration.enrichment.boto3.client")
    def test_enrichment_attaches_tier_metadata(self, mock_boto: MagicMock) -> None:
        """Handler attaches customer tier metadata to enrichment result."""
        mock_boto.return_value = _mock_eventbridge_client()
        event = {"order": _valid_order()}

        result = enrichment_handler(event)

        assert "enrichment" in result
        assert "customer_tier_metadata" in result["enrichment"]
        assert result["enrichment"]["customer_tier_metadata"]["discount_percentage"] == 10

    @patch("src.orchestration.enrichment.boto3.client")
    def test_enrichment_attaches_region_metadata(self, mock_boto: MagicMock) -> None:
        """Handler attaches region metadata to enrichment result."""
        mock_boto.return_value = _mock_eventbridge_client()
        event = {"order": _valid_order()}

        result = enrichment_handler(event)

        assert "region_metadata" in result["enrichment"]
        assert result["enrichment"]["region_metadata"]["warehouse"] == "london-dc1"

    @patch("src.orchestration.enrichment.boto3.client")
    def test_enrichment_classifies_item_categories(self, mock_boto: MagicMock) -> None:
        """Handler adds classification to items."""
        mock_boto.return_value = _mock_eventbridge_client()
        event = {"order": _valid_order()}

        result = enrichment_handler(event)

        items = result["order"]["items"]
        assert "classification" in items[0]
        assert items[0]["classification"]["department"] == "technology"

    @patch("src.orchestration.enrichment.boto3.client")
    def test_enrichment_publishes_success_event(self, mock_boto: MagicMock) -> None:
        """Handler publishes observability event on success."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        event = {"order": _valid_order()}

        enrichment_handler(event)

        mock_client.put_events.assert_called()
        entries = mock_client.put_events.call_args.kwargs.get("Entries")
        assert entries[0]["DetailType"] == "order.enrichment.succeeded"

    @patch("src.orchestration.enrichment.boto3.client")
    def test_enrichment_non_list_items_raises_error(self, mock_boto: MagicMock) -> None:
        """Handler raises OrderEnrichmentError for non-list items."""
        mock_boto.return_value = _mock_eventbridge_client()
        order = _valid_order()
        order["items"] = "not-a-list"
        event = {"order": order}

        with pytest.raises(OrderEnrichmentError) as exc_info:
            enrichment_handler(event)

        assert "not a list" in exc_info.value.reason


# ===========================================================================
# 3. Payment Lambda Tests
# ===========================================================================


class TestCapturePayment:
    """Test the capture_payment pure function."""

    def test_successful_capture_returns_payment_id(self) -> None:
        """Successful payment capture returns a payment_id."""
        order = _valid_order()
        result = capture_payment(order)
        assert result["payment_id"].startswith("PAY-")
        assert len(result["payment_id"]) == 12  # PAY- + 8 hex chars

    def test_successful_capture_returns_captured_status(self) -> None:
        """Successful payment capture has status 'captured'."""
        order = _valid_order()
        result = capture_payment(order)
        assert result["status"] == "captured"

    def test_successful_capture_includes_amount(self) -> None:
        """Successful capture includes correct amount and currency."""
        order = _valid_order()
        result = capture_payment(order)
        assert result["amount"] == 59.98
        assert result["currency"] == "GBP"

    def test_missing_total_value_raises_error(self) -> None:
        """Missing total_value raises PaymentCaptureError."""
        order = _valid_order()
        del order["total_value"]
        with pytest.raises(PaymentCaptureError) as exc_info:
            capture_payment(order)
        assert "Missing total_value" in exc_info.value.reason

    def test_missing_currency_raises_error(self) -> None:
        """Missing currency raises PaymentCaptureError."""
        order = _valid_order()
        del order["currency"]
        with pytest.raises(PaymentCaptureError) as exc_info:
            capture_payment(order)
        assert "Missing currency" in exc_info.value.reason

    def test_invalid_total_value_raises_error(self) -> None:
        """Non-numeric total_value raises PaymentCaptureError."""
        order = _valid_order()
        order["total_value"] = "not-a-number"
        with pytest.raises(PaymentCaptureError) as exc_info:
            capture_payment(order)
        assert "Invalid total_value" in exc_info.value.reason

    def test_negative_amount_raises_error(self) -> None:
        """Negative total_value raises PaymentCaptureError."""
        order = _valid_order()
        order["total_value"] = -50.0
        with pytest.raises(PaymentCaptureError) as exc_info:
            capture_payment(order)
        assert "must be positive" in exc_info.value.reason

    def test_zero_amount_raises_error(self) -> None:
        """Zero total_value raises PaymentCaptureError."""
        order = _valid_order()
        order["total_value"] = 0
        with pytest.raises(PaymentCaptureError) as exc_info:
            capture_payment(order)
        assert "must be positive" in exc_info.value.reason


class TestPaymentHandler:
    """Test the payment Lambda handler with mocked EventBridge."""

    @patch("src.orchestration.payment.boto3.client")
    def test_handler_returns_payment_result(self, mock_boto: MagicMock) -> None:
        """Handler returns payment result with order."""
        mock_boto.return_value = _mock_eventbridge_client()
        event = {"order": _valid_order()}

        result = payment_handler(event)

        assert "payment" in result
        assert result["payment"]["status"] == "captured"
        assert result["payment"]["payment_id"].startswith("PAY-")
        assert result["order"] == _valid_order()

    @patch("src.orchestration.payment.boto3.client")
    def test_handler_publishes_success_event(self, mock_boto: MagicMock) -> None:
        """Handler publishes payment captured event."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        event = {"order": _valid_order()}

        payment_handler(event)

        mock_client.put_events.assert_called()
        entries = mock_client.put_events.call_args.kwargs.get("Entries")
        assert entries[0]["DetailType"] == "order.payment.captured"

    @patch("src.orchestration.payment.boto3.client")
    def test_handler_publishes_failure_event(self, mock_boto: MagicMock) -> None:
        """Handler publishes payment failed event on error."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        order = _valid_order()
        del order["total_value"]
        event = {"order": order}

        with pytest.raises(PaymentCaptureError):
            payment_handler(event)

        mock_client.put_events.assert_called()
        entries = mock_client.put_events.call_args.kwargs.get("Entries")
        assert entries[0]["DetailType"] == "order.payment.failed"


# ===========================================================================
# 4. Inventory Lambda Tests
# ===========================================================================


class TestReserveInventory:
    """Test the reserve_inventory pure function."""

    def test_all_items_get_reservation_ids(self) -> None:
        """Each item receives a unique reservation ID."""
        order = _valid_order()
        result = reserve_inventory(order)
        assert result["total_items_reserved"] == 1
        assert result["reservations"][0]["reservation_id"].startswith("RES-")
        assert result["reservations"][0]["status"] == "reserved"

    def test_multiple_items_all_reserved(self) -> None:
        """Multiple items each get individual reservations."""
        order = _valid_order()
        order["items"].append(
            {
                "product_id": "PROD-002",
                "product_name": "Gadget",
                "category": "electronics",
                "quantity": 3,
                "unit_price": 15.0,
            }
        )
        result = reserve_inventory(order)
        assert result["total_items_reserved"] == 2
        # Unique reservation IDs
        ids = [r["reservation_id"] for r in result["reservations"]]
        assert len(set(ids)) == 2

    def test_missing_items_raises_error(self) -> None:
        """Missing items key raises InventoryReservationError."""
        order = {"order_id": "ORD-TEST"}
        with pytest.raises(InventoryReservationError) as exc_info:
            reserve_inventory(order)
        assert "Missing items" in exc_info.value.reason

    def test_empty_items_raises_error(self) -> None:
        """Empty items list raises InventoryReservationError."""
        order = _valid_order()
        order["items"] = []
        with pytest.raises(InventoryReservationError) as exc_info:
            reserve_inventory(order)
        assert "at least one item" in exc_info.value.reason

    def test_invalid_quantity_raises_error(self) -> None:
        """Non-numeric quantity raises InventoryReservationError."""
        order = _valid_order()
        order["items"][0]["quantity"] = "abc"
        with pytest.raises(InventoryReservationError) as exc_info:
            reserve_inventory(order)
        assert "Invalid quantity" in exc_info.value.reason

    def test_zero_quantity_raises_error(self) -> None:
        """Zero quantity raises InventoryReservationError."""
        order = _valid_order()
        order["items"][0]["quantity"] = 0
        with pytest.raises(InventoryReservationError) as exc_info:
            reserve_inventory(order)
        assert "must be positive" in exc_info.value.reason

    def test_negative_quantity_raises_error(self) -> None:
        """Negative quantity raises InventoryReservationError."""
        order = _valid_order()
        order["items"][0]["quantity"] = -5
        with pytest.raises(InventoryReservationError) as exc_info:
            reserve_inventory(order)
        assert "must be positive" in exc_info.value.reason

    def test_non_list_items_raises_error(self) -> None:
        """Non-list items raises InventoryReservationError."""
        order = _valid_order()
        order["items"] = "not-a-list"
        with pytest.raises(InventoryReservationError) as exc_info:
            reserve_inventory(order)
        assert "must be a list" in exc_info.value.reason


class TestInventoryHandler:
    """Test the inventory Lambda handler with mocked EventBridge."""

    @patch("src.orchestration.inventory.boto3.client")
    def test_handler_returns_inventory_result(self, mock_boto: MagicMock) -> None:
        """Handler returns inventory reservation result with order."""
        mock_boto.return_value = _mock_eventbridge_client()
        event = {"order": _valid_order()}

        result = inventory_handler(event)

        assert "inventory" in result
        assert result["inventory"]["total_items_reserved"] == 1
        assert result["order"] == _valid_order()

    @patch("src.orchestration.inventory.boto3.client")
    def test_handler_publishes_success_event(self, mock_boto: MagicMock) -> None:
        """Handler publishes inventory reserved event."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        event = {"order": _valid_order()}

        inventory_handler(event)

        mock_client.put_events.assert_called()
        entries = mock_client.put_events.call_args.kwargs.get("Entries")
        assert entries[0]["DetailType"] == "order.inventory.reserved"

    @patch("src.orchestration.inventory.boto3.client")
    def test_handler_publishes_failure_event(self, mock_boto: MagicMock) -> None:
        """Handler publishes failure event when reservation fails."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        order = _valid_order()
        order["items"] = []
        event = {"order": order}

        with pytest.raises(InventoryReservationError):
            inventory_handler(event)

        mock_client.put_events.assert_called()
        entries = mock_client.put_events.call_args.kwargs.get("Entries")
        assert entries[0]["DetailType"] == "order.inventory.reservation_failed"


# ===========================================================================
# 5. Notification Lambda Tests
# ===========================================================================


class TestBuildNotificationPayload:
    """Test notification payload construction."""

    def test_payload_built_correctly(self) -> None:
        """Notification payload contains all expected fields."""
        order = _valid_order()
        payment = {"payment_id": "PAY-ABC12345", "status": "captured"}
        inventory = {"total_items_reserved": 1}

        payload = build_notification_payload(order, payment, inventory)

        assert payload["notification_id"].startswith("NTF-")
        assert payload["order_id"] == "ORD-12345678"
        assert payload["customer_id"] == "CUS-ABCDEFGH"
        assert payload["notification_type"] == "fulfilment_confirmation"
        assert "Order ORD-12345678" in payload["subject"]
        assert payload["body"]["payment_id"] == "PAY-ABC12345"
        assert payload["body"]["payment_status"] == "captured"
        assert payload["body"]["items_reserved"] == 1
        assert payload["body"]["total_value"] == 59.98
        assert payload["body"]["currency"] == "GBP"
        assert payload["body"]["item_count"] == 1

    def test_payload_handles_missing_order_fields(self) -> None:
        """Payload uses defaults for missing order fields."""
        payload = build_notification_payload({}, {}, {})
        assert payload["order_id"] == "unknown"
        assert payload["customer_id"] == "unknown"
        assert payload["body"]["item_count"] == 0


class TestSendNotification:
    """Test notification dispatch."""

    def test_send_without_sns_returns_log_only(self) -> None:
        """Without SNS topic, notification logs only."""
        notification = {
            "notification_id": "NTF-12345678",
            "order_id": "ORD-12345678",
            "subject": "Test",
            "body": {},
            "notification_type": "fulfilment_confirmation",
            "sent_at": "2024-01-15T10:30:00Z",
        }
        result = send_notification(notification, sns_client=None)
        assert result["status"] == "sent"
        assert result["channel"] == "log_only"
        assert result["notification_id"] == "NTF-12345678"


class TestNotificationHandler:
    """Test the notification Lambda handler."""

    @patch("src.orchestration.notification.boto3.client")
    def test_handler_returns_workflow_completed(self, mock_boto: MagicMock) -> None:
        """Handler returns workflow_status=completed."""
        mock_boto.return_value = _mock_eventbridge_client()
        event = {
            "order": _valid_order(),
            "payment": {"payment_id": "PAY-ABC12345", "status": "captured"},
            "inventory": {"total_items_reserved": 1},
        }

        result = notification_handler(event)

        assert result["workflow_status"] == "completed"
        assert "completed_at" in result
        assert "notification" in result
        assert result["notification"]["status"] == "sent"

    @patch("src.orchestration.notification.boto3.client")
    def test_handler_publishes_success_event(self, mock_boto: MagicMock) -> None:
        """Handler publishes notification sent event."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        event = {
            "order": _valid_order(),
            "payment": {"payment_id": "PAY-ABC12345", "status": "captured"},
            "inventory": {"total_items_reserved": 1},
        }

        notification_handler(event)

        mock_client.put_events.assert_called()
        entries = mock_client.put_events.call_args.kwargs.get("Entries")
        assert entries[0]["DetailType"] == "order.notification.sent"

    @patch("src.orchestration.notification.boto3.client")
    def test_handler_preserves_order_data(self, mock_boto: MagicMock) -> None:
        """Handler passes through order, payment, and inventory data."""
        mock_boto.return_value = _mock_eventbridge_client()
        order = _valid_order()
        payment = {"payment_id": "PAY-ABC12345", "status": "captured"}
        inventory = {"total_items_reserved": 1}
        event = {"order": order, "payment": payment, "inventory": inventory}

        result = notification_handler(event)

        assert result["order"] == order
        assert result["payment"] == payment
        assert result["inventory"] == inventory


# ===========================================================================
# Error Handling: workflow.failed event publishing
# ===========================================================================


class TestErrorHandlingPublishesFailureEvents:
    """Test that all handlers publish failure events on errors.

    Verifies the error handling state produces correct workflow.failed
    style events for observability (Requirement 4.3).
    """

    @patch("src.orchestration.validation.boto3.client")
    def test_validation_error_publishes_failed_event(self, mock_boto: MagicMock) -> None:
        """Validation failure publishes order.validation.failed."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        order = {"order_id": "ORD-FAIL"}  # Missing many fields

        with pytest.raises(OrderValidationError):
            validation_handler({"order": order})

        entries = mock_client.put_events.call_args.kwargs.get("Entries")
        detail = json.loads(entries[0]["Detail"])
        assert entries[0]["DetailType"] == "order.validation.failed"
        assert detail["order_id"] == "ORD-FAIL"

    @patch("src.orchestration.payment.boto3.client")
    def test_payment_error_publishes_failed_event(self, mock_boto: MagicMock) -> None:
        """Payment failure publishes order.payment.failed."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        order = _valid_order()
        order["total_value"] = "invalid"

        with pytest.raises(PaymentCaptureError):
            payment_handler({"order": order})

        entries = mock_client.put_events.call_args.kwargs.get("Entries")
        assert entries[0]["DetailType"] == "order.payment.failed"

    @patch("src.orchestration.inventory.boto3.client")
    def test_inventory_error_publishes_failed_event(self, mock_boto: MagicMock) -> None:
        """Inventory failure publishes order.inventory.reservation_failed."""
        mock_client = _mock_eventbridge_client()
        mock_boto.return_value = mock_client
        order = _valid_order()
        order["items"] = []

        with pytest.raises(InventoryReservationError):
            inventory_handler({"order": order})

        entries = mock_client.put_events.call_args.kwargs.get("Entries")
        assert entries[0]["DetailType"] == "order.inventory.reservation_failed"

    @patch("src.orchestration.notification.boto3.client")
    def test_notification_unexpected_error_publishes_failed_event(
        self, mock_boto: MagicMock
    ) -> None:
        """Unexpected notification error publishes order.notification.failed."""
        mock_client = MagicMock()
        # First put_events call succeeds (the failure event), but cause
        # an exception in build_notification_payload by passing bad data
        mock_client.put_events.return_value = {"FailedEntryCount": 0}
        mock_boto.return_value = mock_client

        # Force an unexpected error by patching build_notification_payload
        with (
            patch(
                "src.orchestration.notification.build_notification_payload",
                side_effect=RuntimeError("Unexpected failure"),
            ),
            pytest.raises(NotificationError),
        ):
            notification_handler(
                {
                    "order": _valid_order(),
                    "payment": {},
                    "inventory": {},
                }
            )

        # Should have published a failure event
        assert mock_client.put_events.called
        last_call = mock_client.put_events.call_args
        entries = last_call.kwargs.get("Entries")
        assert entries[0]["DetailType"] == "order.notification.failed"
