"""Unit tests for the Migration Adapter module.

Tests cover:
- Field translation from legacy format to platform schema
- Unmapped field preservation in metadata.legacy_fields
- Item (line item) translation with nested field mapping
- API Gateway handler happy path
- Error handling: invalid JSON, publish failures
- Metrics emission for success and failure
- Lambda handler integration
- Requirements: 9.1, 9.2, 9.3, 9.4
"""

import json
from unittest.mock import MagicMock, patch

import pytest

from src.migration.adapter import MigrationAdapter, handler

SAMPLE_FIELD_MAPPING = {
    "mapping_version": "1.0",
    "mappings": {
        "orderNumber": "order_id",
        "custRef": "customer_id",
        "custLevel": "customer_tier",
        "orderTotal": "total_value",
        "orderCurrency": "currency",
        "orderDate": "timestamp",
        "lineItems": "items",
        "region": "source_region",
    },
    "item_mappings": {
        "sku": "product_id",
        "name": "product_name",
        "cat": "category",
        "qty": "quantity",
        "price": "unit_price",
    },
}

SAMPLE_LEGACY_REQUEST = {
    "orderNumber": "ORD-ABC12345",
    "custRef": "CUS-XYZ99999",
    "custLevel": "gold",
    "orderTotal": 149.99,
    "orderCurrency": "GBP",
    "orderDate": "2024-01-15T10:30:00",
    "region": "eu-west-2",
    "lineItems": [
        {
            "sku": "PROD-001",
            "name": "Widget Pro",
            "cat": "electronics",
            "qty": 2,
            "price": 49.99,
        },
        {
            "sku": "PROD-002",
            "name": "Gadget Lite",
            "cat": "accessories",
            "qty": 1,
            "price": 50.01,
        },
    ],
}


@pytest.fixture
def mock_cloudwatch():
    """Create a mock CloudWatch client."""
    return MagicMock()


@pytest.fixture
def mock_eventbridge():
    """Create a mock EventBridge client."""
    client = MagicMock()
    client.put_events.return_value = {
        "FailedEntryCount": 0,
        "Entries": [{"EventId": "evt-12345"}],
    }
    return client


@pytest.fixture
def adapter(mock_cloudwatch, mock_eventbridge):
    """Create a MigrationAdapter with mock clients."""
    return MigrationAdapter(
        field_mapping=SAMPLE_FIELD_MAPPING,
        event_bus_name="ecommerce-analytics",
        cloudwatch_client=mock_cloudwatch,
        eventbridge_client=mock_eventbridge,
    )


class TestTranslate:
    """Tests for MigrationAdapter.translate() method."""

    def test_maps_all_top_level_fields(self, adapter):
        """All mapped legacy fields should appear as platform schema fields."""
        result = adapter.translate(SAMPLE_LEGACY_REQUEST)

        assert result["order_id"] == "ORD-ABC12345"
        assert result["customer_id"] == "CUS-XYZ99999"
        assert result["customer_tier"] == "gold"
        assert result["total_value"] == 149.99
        assert result["currency"] == "GBP"
        assert result["timestamp"] == "2024-01-15T10:30:00"
        assert result["source_region"] == "eu-west-2"

    def test_translates_line_items(self, adapter):
        """Line items should have their fields mapped via item_mappings."""
        result = adapter.translate(SAMPLE_LEGACY_REQUEST)

        items = result["items"]
        assert len(items) == 2
        assert items[0]["product_id"] == "PROD-001"
        assert items[0]["product_name"] == "Widget Pro"
        assert items[0]["category"] == "electronics"
        assert items[0]["quantity"] == 2
        assert items[0]["unit_price"] == 49.99

    def test_unmapped_fields_in_metadata(self, adapter):
        """Fields not in the mapping should appear in metadata.legacy_fields."""
        legacy_with_extra = {
            **SAMPLE_LEGACY_REQUEST,
            "legacyTrackingId": "TRK-999",
            "internalNote": "Rush order",
        }

        result = adapter.translate(legacy_with_extra)

        legacy_fields = result["metadata"]["legacy_fields"]
        assert legacy_fields["legacyTrackingId"] == "TRK-999"
        assert legacy_fields["internalNote"] == "Rush order"

    def test_empty_legacy_fields_when_all_mapped(self, adapter):
        """When all fields are mapped, legacy_fields should be empty."""
        result = adapter.translate(SAMPLE_LEGACY_REQUEST)

        # All fields in SAMPLE_LEGACY_REQUEST are in the mapping
        assert result["metadata"]["legacy_fields"] == {}

    def test_metadata_includes_mapping_version(self, adapter):
        """Metadata should include the mapping version for traceability."""
        result = adapter.translate(SAMPLE_LEGACY_REQUEST)

        assert result["metadata"]["mapping_version"] == "1.0"
        assert result["metadata"]["source"] == "migration_adapter"

    def test_unmapped_item_fields_preserved(self, adapter):
        """Unmapped fields within line items should be preserved."""
        legacy = {
            "orderNumber": "ORD-TEST0001",
            "lineItems": [
                {
                    "sku": "PROD-001",
                    "name": "Widget",
                    "cat": "electronics",
                    "qty": 1,
                    "price": 9.99,
                    "legacyDiscount": 0.1,
                    "warehouse": "WH-NORTH",
                },
            ],
        }

        result = adapter.translate(legacy)

        item = result["items"][0]
        assert item["_legacy_fields"]["legacyDiscount"] == 0.1
        assert item["_legacy_fields"]["warehouse"] == "WH-NORTH"

    def test_empty_request_produces_metadata_only(self, adapter):
        """An empty legacy request should still produce metadata."""
        result = adapter.translate({})

        assert "metadata" in result
        assert result["metadata"]["legacy_fields"] == {}
        assert result["metadata"]["mapping_version"] == "1.0"

    def test_partial_mapping_preserves_unmapped(self, adapter):
        """Only present mapped fields are translated; rest are unmapped."""
        legacy = {
            "orderNumber": "ORD-PART0001",
            "unknownField1": "value1",
            "unknownField2": 42,
        }

        result = adapter.translate(legacy)

        assert result["order_id"] == "ORD-PART0001"
        assert result["metadata"]["legacy_fields"]["unknownField1"] == "value1"
        assert result["metadata"]["legacy_fields"]["unknownField2"] == 42


class TestHandleRequest:
    """Tests for MigrationAdapter.handle_request() API Gateway handler."""

    def test_successful_translation_and_publish(self, adapter, mock_eventbridge):
        """Happy path: valid legacy request is translated and published."""
        api_event = {
            "body": json.dumps(SAMPLE_LEGACY_REQUEST),
            "httpMethod": "POST",
            "path": "/legacy/orders",
        }

        response = adapter.handle_request(api_event)

        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        assert body["event_id"] == "evt-12345"
        assert body["event_type"] == "order.placed"
        assert body["translated_fields"] == 8

        # Verify EventBridge was called
        mock_eventbridge.put_events.assert_called_once()
        call_args = mock_eventbridge.put_events.call_args
        entry = call_args.kwargs["Entries"][0]
        assert entry["Source"] == "ecommerce.migration"
        assert entry["DetailType"] == "order.placed"
        assert entry["EventBusName"] == "ecommerce-analytics"

    def test_custom_event_type_from_payload(self, adapter, mock_eventbridge):
        """eventType field in legacy payload determines the detail-type."""
        legacy = {**SAMPLE_LEGACY_REQUEST, "eventType": "payment.processed"}
        api_event = {"body": json.dumps(legacy)}

        response = adapter.handle_request(api_event)

        assert response["statusCode"] == 200
        call_args = mock_eventbridge.put_events.call_args
        entry = call_args.kwargs["Entries"][0]
        assert entry["DetailType"] == "payment.processed"

    def test_invalid_json_body_returns_400(self, adapter):
        """Malformed JSON in the body should return 400."""
        api_event = {"body": "not valid json {{{"}

        response = adapter.handle_request(api_event)

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "Invalid JSON body" in body["error"]

    def test_non_object_body_returns_400(self, adapter):
        """Body that isn't a JSON object should return 400."""
        api_event = {"body": json.dumps([1, 2, 3])}

        response = adapter.handle_request(api_event)

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "must be a JSON object" in body["error"]

    def test_eventbridge_publish_failure_returns_502(self, adapter, mock_eventbridge):
        """When EventBridge publish fails, return 502."""
        mock_eventbridge.put_events.return_value = {
            "FailedEntryCount": 1,
            "Entries": [
                {
                    "ErrorCode": "InternalFailure",
                    "ErrorMessage": "Service unavailable",
                }
            ],
        }
        api_event = {"body": json.dumps(SAMPLE_LEGACY_REQUEST)}

        response = adapter.handle_request(api_event)

        assert response["statusCode"] == 502
        body = json.loads(response["body"])
        assert "Failed to publish" in body["error"]

    def test_body_as_dict_handled(self, adapter, mock_eventbridge):
        """Body may already be parsed as dict (non-proxy integration)."""
        api_event = {"body": SAMPLE_LEGACY_REQUEST}

        response = adapter.handle_request(api_event)

        assert response["statusCode"] == 200

    def test_unmapped_fields_listed_in_response(self, adapter, mock_eventbridge):
        """Response body should list unmapped field names."""
        legacy = {**SAMPLE_LEGACY_REQUEST, "extraField": "hello"}
        api_event = {"body": json.dumps(legacy)}

        response = adapter.handle_request(api_event)

        body = json.loads(response["body"])
        assert "extraField" in body["unmapped_fields"]


class TestMetricsEmission:
    """Tests for CloudWatch metrics emission."""

    def test_success_metrics_emitted(self, adapter, mock_cloudwatch):
        """Successful translation should emit success and latency metrics."""
        api_event = {"body": json.dumps(SAMPLE_LEGACY_REQUEST)}

        adapter.handle_request(api_event)

        mock_cloudwatch.put_metric_data.assert_called_once()
        call_args = mock_cloudwatch.put_metric_data.call_args
        assert call_args.kwargs["Namespace"] == "EcommerceAnalytics/Migration"

        metric_data = call_args.kwargs["MetricData"]
        metric_names = [m["MetricName"] for m in metric_data]
        assert "translation_success_count" in metric_names
        assert "translation_latency_ms" in metric_names
        assert "legacy_event_count" in metric_names

    def test_failure_metrics_emitted(self, adapter, mock_cloudwatch, mock_eventbridge):
        """Failed translation should emit failure metrics."""
        mock_eventbridge.put_events.return_value = {
            "FailedEntryCount": 1,
            "Entries": [{"ErrorCode": "InternalFailure", "ErrorMessage": "fail"}],
        }
        api_event = {"body": json.dumps(SAMPLE_LEGACY_REQUEST)}

        adapter.handle_request(api_event)

        mock_cloudwatch.put_metric_data.assert_called_once()
        metric_data = mock_cloudwatch.put_metric_data.call_args.kwargs["MetricData"]
        metric_names = [m["MetricName"] for m in metric_data]
        assert "translation_failure_count" in metric_names
        assert "legacy_event_count" in metric_names

    def test_metrics_failure_does_not_crash_request(self, adapter, mock_cloudwatch):
        """If metrics emission fails, the request should still succeed."""
        mock_cloudwatch.put_metric_data.side_effect = Exception("CloudWatch error")
        api_event = {"body": json.dumps(SAMPLE_LEGACY_REQUEST)}

        response = adapter.handle_request(api_event)

        # Request should still return 200
        assert response["statusCode"] == 200


class TestFromMappingFile:
    """Tests for the from_mapping_file class method."""

    def test_loads_from_default_path(self):
        """Should load from the bundled field_mapping.json."""
        adapter = MigrationAdapter.from_mapping_file(
            cloudwatch_client=MagicMock(),
            eventbridge_client=MagicMock(),
        )
        # Verify the mapping was loaded by checking a known field
        # The bundled file uses 'field_mappings' key with 'orderNumber' -> 'order_id'
        result = adapter.translate({"orderNumber": "ORD-TEST0001"})
        assert result["order_id"] == "ORD-TEST0001"
        assert result["metadata"]["mapping_version"] == "1.0"

    def test_loads_from_custom_path(self, tmp_path):
        """Should load from a specified custom path."""
        custom_mapping = {
            "mapping_version": "2.0",
            "mappings": {"legacyId": "platform_id"},
            "item_mappings": {},
        }
        mapping_file = tmp_path / "custom_mapping.json"
        mapping_file.write_text(json.dumps(custom_mapping))

        adapter = MigrationAdapter.from_mapping_file(
            mapping_path=mapping_file,
            cloudwatch_client=MagicMock(),
            eventbridge_client=MagicMock(),
        )
        result = adapter.translate({"legacyId": "LEGACY-001"})
        assert result["platform_id"] == "LEGACY-001"
        assert result["metadata"]["mapping_version"] == "2.0"


class TestLambdaHandler:
    """Tests for the module-level Lambda handler function."""

    @patch("src.migration.adapter.MigrationAdapter.from_mapping_file")
    def test_handler_delegates_to_adapter(self, mock_from_file):
        """Lambda handler should create adapter and call handle_request."""
        mock_adapter = MagicMock()
        mock_adapter.handle_request.return_value = {
            "statusCode": 200,
            "body": json.dumps({"message": "ok"}),
        }
        mock_from_file.return_value = mock_adapter

        event = {"body": json.dumps({"orderNumber": "ORD-TEST0001"})}
        result = handler(event, None)

        assert result["statusCode"] == 200
        mock_adapter.handle_request.assert_called_once_with(event)
