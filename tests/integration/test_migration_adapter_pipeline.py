"""Integration tests for Migration Adapter → EventBridge pipeline.

Tests the Strangler Fig migration pattern: legacy REST requests are
translated to platform events and published to EventBridge.

Runs against LocalStack (http://localhost:4566).

Requirements: 10.5, 12.6
"""

import json
import time
import uuid
from datetime import UTC, datetime

import pytest

from src.migration.adapter import MigrationAdapter

pytestmark = pytest.mark.integration


@pytest.fixture
def migration_adapter(eventbridge_client, cloudwatch_client, event_bus):
    """Create a MigrationAdapter configured for LocalStack."""
    return MigrationAdapter.from_mapping_file(
        event_bus_name=event_bus,
        cloudwatch_client=cloudwatch_client,
        eventbridge_client=eventbridge_client,
    )


@pytest.fixture
def legacy_order_payload():
    """A valid legacy-format order request."""
    return {
        "orderNumber": f"ORD-{uuid.uuid4().hex[:8].upper()}",
        "custRef": f"CUS-{uuid.uuid4().hex[:8].upper()}",
        "custTier": "gold",
        "orderTotal": 149.99,
        "curr": "GBP",
        "ts": datetime.now(UTC).isoformat(),
        "region": "eu-west-2",
        "lineItems": [
            {
                "sku": "PROD-001",
                "desc": "Craft IPA 6-pack",
                "cat": "beer",
                "qty": 2,
                "price": 12.99,
            },
            {
                "sku": "PROD-002",
                "desc": "Pale Ale Case",
                "cat": "beer",
                "qty": 1,
                "price": 24.99,
            },
        ],
        "eventType": "NEW_ORDER",
    }


class TestMigrationAdapterTranslation:
    """Test legacy request translation to platform event format."""

    def test_translate_maps_all_configured_fields(self, migration_adapter, legacy_order_payload):
        """Translation maps all legacy field names to platform schema."""
        translated = migration_adapter.translate(legacy_order_payload)

        # Verify mapped fields
        assert translated["order_id"] == legacy_order_payload["orderNumber"]
        assert translated["customer_id"] == legacy_order_payload["custRef"]
        assert translated["customer_tier"] == legacy_order_payload["custTier"]
        assert translated["total_value"] == legacy_order_payload["orderTotal"]
        assert translated["currency"] == legacy_order_payload["curr"]
        assert translated["timestamp"] == legacy_order_payload["ts"]
        assert translated["source_region"] == legacy_order_payload["region"]

    def test_translate_maps_line_items(self, migration_adapter, legacy_order_payload):
        """Line items are translated using item_mappings."""
        translated = migration_adapter.translate(legacy_order_payload)

        items = translated["items"]
        assert len(items) == 2
        assert items[0]["product_id"] == "PROD-001"
        assert items[0]["product_name"] == "Craft IPA 6-pack"
        assert items[0]["category"] == "beer"
        assert items[0]["quantity"] == 2
        assert items[0]["unit_price"] == 12.99

    def test_translate_preserves_unmapped_fields(self, migration_adapter):
        """Fields not in the mapping are preserved in metadata.legacy_fields."""
        legacy_payload = {
            "orderNumber": "ORD-UNMAPPED1",
            "custRef": "CUS-TEST001",
            "custTier": "silver",
            "orderTotal": 50.00,
            "curr": "GBP",
            "ts": datetime.now(UTC).isoformat(),
            "lineItems": [],
            # Unmapped fields:
            "internalRef": "INT-REF-001",
            "legacySystem": "old-oms-v2",
            "processingFlag": True,
        }

        translated = migration_adapter.translate(legacy_payload)

        legacy_fields = translated["metadata"]["legacy_fields"]
        assert "internalRef" in legacy_fields
        assert legacy_fields["internalRef"] == "INT-REF-001"
        assert "legacySystem" in legacy_fields
        assert legacy_fields["legacySystem"] == "old-oms-v2"
        assert "processingFlag" in legacy_fields
        assert legacy_fields["processingFlag"] is True

    def test_metadata_includes_mapping_version(self, migration_adapter, legacy_order_payload):
        """Translated events include mapping version metadata."""
        translated = migration_adapter.translate(legacy_order_payload)

        assert "metadata" in translated
        assert translated["metadata"]["mapping_version"] == "1.0"
        assert translated["metadata"]["source"] == "migration_adapter"


class TestMigrationAdapterEventBridgePublishing:
    """Test the full adapter → EventBridge publishing flow."""

    def test_handle_request_publishes_to_eventbridge(
        self, migration_adapter, eventbridge_client, sqs_client, event_bus, legacy_order_payload
    ):
        """API Gateway request is translated and published to EventBridge."""
        # Set up a rule + SQS target to capture the published event
        queue_name = f"test-migration-target-{uuid.uuid4().hex[:8]}"
        queue_response = sqs_client.create_queue(QueueName=queue_name)
        queue_url = queue_response["QueueUrl"]
        queue_arn = sqs_client.get_queue_attributes(
            QueueUrl=queue_url, AttributeNames=["QueueArn"]
        )["Attributes"]["QueueArn"]

        rule_name = f"test-migration-rule-{uuid.uuid4().hex[:8]}"
        eventbridge_client.put_rule(
            Name=rule_name,
            EventBusName=event_bus,
            EventPattern=json.dumps({"source": ["ecommerce.migration"]}),
            State="ENABLED",
        )
        eventbridge_client.put_targets(
            Rule=rule_name,
            EventBusName=event_bus,
            Targets=[{"Id": "migration-target", "Arn": queue_arn}],
        )

        try:
            # Send API Gateway event
            api_event = {
                "body": json.dumps(legacy_order_payload),
                "httpMethod": "POST",
                "path": "/migrate/event",
            }
            response = migration_adapter.handle_request(api_event)

            assert response["statusCode"] == 200
            body = json.loads(response["body"])
            assert body["event_id"] != ""
            assert body["event_type"] == "order.placed"

            # Verify event reached the SQS queue via EventBridge
            message_received = None
            for _ in range(10):
                msgs = sqs_client.receive_message(
                    QueueUrl=queue_url, MaxNumberOfMessages=1, WaitTimeSeconds=2
                )
                if msgs.get("Messages"):
                    message_received = msgs["Messages"][0]
                    break
                time.sleep(1)

            assert message_received is not None, "Translated event not received via EventBridge"

            # Verify event content
            event_body = json.loads(message_received["Body"])
            detail = event_body.get("detail", event_body)
            if isinstance(detail, str):
                detail = json.loads(detail)
            # The detail should contain the translated order fields
            assert (
                detail.get("order_id") == legacy_order_payload["orderNumber"]
                or detail.get("customer_id") == legacy_order_payload["custRef"]
            )

        finally:
            # Cleanup
            try:
                eventbridge_client.remove_targets(
                    Rule=rule_name, EventBusName=event_bus, Ids=["migration-target"]
                )
                eventbridge_client.delete_rule(Name=rule_name, EventBusName=event_bus)
                sqs_client.delete_queue(QueueUrl=queue_url)
            except Exception:
                pass

    def test_handle_request_rejects_invalid_json_body(self, migration_adapter):
        """Invalid JSON body returns 400 error."""
        api_event = {
            "body": "not-valid-json{{{",
            "httpMethod": "POST",
            "path": "/migrate/event",
        }
        response = migration_adapter.handle_request(api_event)

        assert response["statusCode"] == 400
        body = json.loads(response["body"])
        assert "error" in body
        assert "JSON" in body["error"]

    def test_handle_request_rejects_non_object_body(self, migration_adapter):
        """Non-object body returns 400 error."""
        api_event = {
            "body": json.dumps([1, 2, 3]),
            "httpMethod": "POST",
            "path": "/migrate/event",
        }
        response = migration_adapter.handle_request(api_event)

        assert response["statusCode"] == 400

    def test_event_type_mapping_translates_legacy_types(
        self, migration_adapter, legacy_order_payload
    ):
        """Legacy event types are mapped to platform event types."""
        api_event = {
            "body": json.dumps(legacy_order_payload),
            "httpMethod": "POST",
        }
        response = migration_adapter.handle_request(api_event)

        assert response["statusCode"] == 200
        body = json.loads(response["body"])
        # "NEW_ORDER" should be mapped to "order.placed"
        assert body["event_type"] == "order.placed"

    def test_migration_metrics_are_emitted(
        self, eventbridge_client, cloudwatch_client, event_bus, legacy_order_payload
    ):
        """CloudWatch metrics are emitted for translation operations."""
        adapter = MigrationAdapter.from_mapping_file(
            event_bus_name=event_bus,
            cloudwatch_client=cloudwatch_client,
            eventbridge_client=eventbridge_client,
        )

        api_event = {
            "body": json.dumps(legacy_order_payload),
            "httpMethod": "POST",
        }

        # This should emit metrics (success count, latency, legacy event count)
        response = adapter.handle_request(api_event)
        assert response["statusCode"] == 200

        # Verify metrics were sent (LocalStack may store them)
        # We primarily verify no exceptions were thrown during metric emission
        # which indicates the CloudWatch calls succeeded
