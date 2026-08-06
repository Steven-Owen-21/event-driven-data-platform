"""Integration tests for EventBridge → SQS → Lambda consumer pipeline.

Tests the end-to-end flow of publishing events to EventBridge, routing them
to SQS queues via rules, and consuming them with Lambda consumer logic.

Runs against LocalStack (http://localhost:4566).

Requirements: 4.9, 10.5, 12.6
"""

import json
import time
import uuid
from datetime import UTC, datetime

import pytest

from src.consumers.metrics_emitter import MetricsEmitter
from src.consumers.order_consumer import OrderConsumer
from src.consumers.structured_logger import StructuredLogger
from src.producers.event_publisher import EventPublisher
from src.schemas.validator import SchemaValidator

pytestmark = pytest.mark.integration


class TestEventBridgeToSQSPipeline:
    """Test the EventBridge → SQS → Lambda consumer end-to-end flow."""

    def test_publish_event_reaches_sqs_via_eventbridge_rule(
        self, eventbridge_client, sqs_client, event_bus, sqs_queue, sample_order_event
    ):
        """Events published to EventBridge are routed to SQS via a rule."""
        # Get SQS queue ARN for the target
        queue_attrs = sqs_client.get_queue_attributes(
            QueueUrl=sqs_queue, AttributeNames=["QueueArn"]
        )
        queue_arn = queue_attrs["Attributes"]["QueueArn"]

        # Create a rule that routes order.placed events to the SQS queue
        rule_name = f"test-order-rule-{uuid.uuid4().hex[:8]}"
        eventbridge_client.put_rule(
            Name=rule_name,
            EventBusName=event_bus,
            EventPattern=json.dumps(
                {
                    "detail-type": ["order.placed"],
                }
            ),
            State="ENABLED",
        )
        eventbridge_client.put_targets(
            Rule=rule_name,
            EventBusName=event_bus,
            Targets=[{"Id": "sqs-target", "Arn": queue_arn}],
        )

        # Publish an event via the event publisher
        schema_validator = SchemaValidator()
        publisher = EventPublisher(
            event_bus_name=event_bus,
            schema_validator=schema_validator,
            eventbridge_client=eventbridge_client,
        )
        result = publisher.publish_event("order.placed", sample_order_event)
        assert result.success is True
        assert result.event_id != ""

        # Poll SQS for the message (with timeout)
        message_received = None
        for _ in range(10):
            response = sqs_client.receive_message(
                QueueUrl=sqs_queue,
                MaxNumberOfMessages=1,
                WaitTimeSeconds=2,
            )
            messages = response.get("Messages", [])
            if messages:
                message_received = messages[0]
                break
            time.sleep(1)

        assert message_received is not None, "Message was not routed to SQS queue"

        # Verify the message body contains the original event detail
        body = json.loads(message_received["Body"])
        # EventBridge wraps the event: body contains detail, detail-type, source, etc.
        assert body.get("detail-type") == "order.placed" or (
            "detail" in body and body["detail"].get("order_id") == sample_order_event["order_id"]
        )

    def test_consumer_processes_sqs_message_successfully(
        self, sqs_client, s3_client, sqs_queue, s3_bucket, sample_order_event
    ):
        """Lambda consumer processes messages from SQS and writes to S3."""
        # Send a message directly to the SQS queue (simulating EventBridge delivery)
        sqs_client.send_message(
            QueueUrl=sqs_queue,
            MessageBody=json.dumps(
                {
                    "detail-type": "order.placed",
                    "detail": sample_order_event,
                    "order_id": sample_order_event["order_id"],
                    **sample_order_event,
                }
            ),
        )

        # Simulate Lambda consumer receiving the batch from SQS
        response = sqs_client.receive_message(
            QueueUrl=sqs_queue,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=5,
        )
        messages = response.get("Messages", [])
        assert len(messages) >= 1

        # Build the SQS event format Lambda receives
        sqs_event = {
            "Records": [
                {
                    "messageId": msg["MessageId"],
                    "body": msg["Body"],
                    "receiptHandle": msg["ReceiptHandle"],
                    "messageAttributes": {},
                }
                for msg in messages
            ]
        }

        # Process with the order consumer
        logger = StructuredLogger(service_name="test-order-consumer")
        metrics = MetricsEmitter(
            namespace="Test/Consumers",
            service_name="test-order-consumer",
            cloudwatch_client=None,  # Metrics not sent in test
        )
        consumer = OrderConsumer(
            metrics_emitter=metrics,
            logger=logger,
            s3_client=s3_client,
            raw_bucket=s3_bucket,
        )
        result = consumer.handle_batch(sqs_event)

        # Verify no failures
        assert result["batchItemFailures"] == []

        # Verify the event was written to S3
        objects = s3_client.list_objects_v2(Bucket=s3_bucket)
        assert objects["KeyCount"] >= 1
        keys = [obj["Key"] for obj in objects["Contents"]]
        assert any("order_placed" in key or "order.placed" in key for key in keys)

    def test_consumer_reports_batch_failures_for_invalid_messages(self, s3_client, s3_bucket):
        """Consumer correctly reports failed messages in BatchItemFailures."""
        logger = StructuredLogger(service_name="test-order-consumer")
        metrics = MetricsEmitter(
            namespace="Test/Consumers",
            service_name="test-order-consumer",
            cloudwatch_client=None,
        )
        consumer = OrderConsumer(
            metrics_emitter=metrics,
            logger=logger,
            s3_client=s3_client,
            raw_bucket=s3_bucket,
        )

        # Create a batch with one valid and one invalid message
        sqs_event = {
            "Records": [
                {
                    "messageId": "msg-valid-001",
                    "body": json.dumps(
                        {
                            "detail-type": "order.placed",
                            "order_id": "ORD-VALID001",
                            "timestamp": datetime.now(UTC).isoformat(),
                        }
                    ),
                    "messageAttributes": {},
                },
                {
                    "messageId": "msg-invalid-002",
                    "body": "not-valid-json{{{",
                    "messageAttributes": {},
                },
            ]
        }

        result = consumer.handle_batch(sqs_event)

        # Invalid message should appear in failures
        failed_ids = [f["itemIdentifier"] for f in result["batchItemFailures"]]
        assert "msg-invalid-002" in failed_ids

    def test_batch_publish_multiple_events(
        self, eventbridge_client, event_bus, sample_order_event, sample_payment_event
    ):
        """Batch publishing validates and publishes multiple events."""
        schema_validator = SchemaValidator()
        publisher = EventPublisher(
            event_bus_name=event_bus,
            schema_validator=schema_validator,
            eventbridge_client=eventbridge_client,
        )

        events = [
            {"event_type": "order.placed", "detail": sample_order_event},
            {"event_type": "payment.processed", "detail": sample_payment_event},
        ]
        result = publisher.publish_batch(events)

        assert result.success_count == 2
        assert result.failure_count == 0
        assert result.total == 2

    def test_invalid_event_rejected_before_publish(self, eventbridge_client, event_bus):
        """Events failing schema validation are not published."""
        schema_validator = SchemaValidator()
        publisher = EventPublisher(
            event_bus_name=event_bus,
            schema_validator=schema_validator,
            eventbridge_client=eventbridge_client,
        )

        from src.producers.event_publisher import EventValidationError

        invalid_event = {"order_id": "bad"}  # Missing required fields
        with pytest.raises(EventValidationError):
            publisher.publish_event("order.placed", invalid_event)
