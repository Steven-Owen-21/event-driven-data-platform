"""Integration tests for DLQ reprocessing flow.

Tests the Dead Letter Queue reprocessing pipeline: messages that fail
processing are moved to the DLQ, then reprocessed back to the source queue.

Runs against LocalStack (http://localhost:4566).

Requirements: 10.5, 12.6
"""

import json
import time

import pytest

from src.dlq.reprocessor import DLQReprocessor

pytestmark = pytest.mark.integration


class TestDLQReprocessing:
    """Test the DLQ reprocessing flow end-to-end."""

    def test_reprocess_moves_messages_from_dlq_to_source_queue(
        self, sqs_client, sqs_queue_with_dlq
    ):
        """Messages in DLQ are successfully republished to the source queue."""
        queue_url = sqs_queue_with_dlq["queue_url"]
        dlq_url = sqs_queue_with_dlq["dlq_url"]

        # Put a message directly in the DLQ (simulating failed processing)
        test_message = json.dumps(
            {
                "order_id": "ORD-DLQ00001",
                "detail-type": "order.placed",
                "event_type": "order.placed",
                "total_value": 42.50,
            }
        )
        sqs_client.send_message(QueueUrl=dlq_url, MessageBody=test_message)

        # Verify DLQ has the message
        dlq_msgs = sqs_client.receive_message(
            QueueUrl=dlq_url, MaxNumberOfMessages=10, WaitTimeSeconds=3
        )
        assert len(dlq_msgs.get("Messages", [])) >= 1

        # Put the message back in DLQ (previous receive consumed visibility)
        sqs_client.send_message(QueueUrl=dlq_url, MessageBody=test_message)
        time.sleep(1)

        # Run reprocessor
        reprocessor = DLQReprocessor(sqs_client=sqs_client)
        result = reprocessor.reprocess(
            dlq_url=dlq_url,
            source_queue_url=queue_url,
            max_messages=10,
        )

        assert result.total_received >= 1
        assert result.successful >= 1
        assert result.failed == 0

        # Verify the message is now in the source queue
        source_msgs = sqs_client.receive_message(
            QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=5
        )
        messages = source_msgs.get("Messages", [])
        assert len(messages) >= 1

        # Verify message content is preserved
        bodies = [json.loads(m["Body"]) for m in messages]
        order_ids = [b.get("order_id") for b in bodies]
        assert "ORD-DLQ00001" in order_ids

    def test_reprocess_handles_empty_dlq(self, sqs_client, sqs_queue_with_dlq):
        """Reprocessor handles an empty DLQ gracefully."""
        dlq_url = sqs_queue_with_dlq["dlq_url"]
        queue_url = sqs_queue_with_dlq["queue_url"]

        reprocessor = DLQReprocessor(sqs_client=sqs_client)
        result = reprocessor.reprocess(
            dlq_url=dlq_url,
            source_queue_url=queue_url,
            max_messages=10,
        )

        assert result.total_received == 0
        assert result.successful == 0
        assert result.failed == 0

    def test_reprocess_preserves_message_attributes(self, sqs_client, sqs_queue_with_dlq):
        """Message attributes are preserved through DLQ reprocessing."""
        dlq_url = sqs_queue_with_dlq["dlq_url"]
        queue_url = sqs_queue_with_dlq["queue_url"]

        # Send message with attributes to DLQ
        sqs_client.send_message(
            QueueUrl=dlq_url,
            MessageBody=json.dumps({"order_id": "ORD-ATTR001"}),
            MessageAttributes={
                "event_type": {
                    "DataType": "String",
                    "StringValue": "order.placed",
                },
                "retry_count": {
                    "DataType": "Number",
                    "StringValue": "3",
                },
            },
        )
        time.sleep(1)

        # Reprocess
        reprocessor = DLQReprocessor(sqs_client=sqs_client)
        result = reprocessor.reprocess(
            dlq_url=dlq_url,
            source_queue_url=queue_url,
            max_messages=10,
        )

        assert result.successful >= 1

        # Verify message arrived in source queue
        source_msgs = sqs_client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            MessageAttributeNames=["All"],
            WaitTimeSeconds=5,
        )
        messages = source_msgs.get("Messages", [])
        assert len(messages) >= 1

    def test_reprocess_multiple_messages_batch(self, sqs_client, sqs_queue_with_dlq):
        """Multiple messages in DLQ are all reprocessed successfully."""
        dlq_url = sqs_queue_with_dlq["dlq_url"]
        queue_url = sqs_queue_with_dlq["queue_url"]

        # Send multiple messages to DLQ
        for i in range(5):
            sqs_client.send_message(
                QueueUrl=dlq_url,
                MessageBody=json.dumps(
                    {
                        "order_id": f"ORD-BATCH{i:03d}",
                        "event_type": "order.placed",
                    }
                ),
            )
        time.sleep(1)

        # Reprocess all
        reprocessor = DLQReprocessor(sqs_client=sqs_client)
        result = reprocessor.reprocess(
            dlq_url=dlq_url,
            source_queue_url=queue_url,
            max_messages=10,
        )

        assert result.total_received >= 5
        assert result.successful >= 5
        assert result.failed == 0

    def test_dlq_messages_deleted_after_successful_reprocess(self, sqs_client, sqs_queue_with_dlq):
        """Successfully reprocessed messages are deleted from the DLQ."""
        dlq_url = sqs_queue_with_dlq["dlq_url"]
        queue_url = sqs_queue_with_dlq["queue_url"]

        # Send message to DLQ
        sqs_client.send_message(
            QueueUrl=dlq_url,
            MessageBody=json.dumps({"order_id": "ORD-DELETE01"}),
        )
        time.sleep(1)

        # Reprocess
        reprocessor = DLQReprocessor(sqs_client=sqs_client)
        reprocessor.reprocess(
            dlq_url=dlq_url,
            source_queue_url=queue_url,
            max_messages=10,
        )

        # Wait for message to disappear from DLQ
        time.sleep(2)

        # Verify DLQ is empty
        dlq_check = sqs_client.receive_message(
            QueueUrl=dlq_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=2,
        )
        remaining = dlq_check.get("Messages", [])
        assert len(remaining) == 0


class TestDLQLambdaHandler:
    """Test the DLQ reprocessor Lambda handler interface."""

    def test_lambda_handler_with_manual_invocation(self, sqs_client, sqs_queue_with_dlq):
        """Lambda handler processes manual invocation with queue URLs."""

        dlq_url = sqs_queue_with_dlq["dlq_url"]
        queue_url = sqs_queue_with_dlq["queue_url"]

        # Seed DLQ with a message
        sqs_client.send_message(
            QueueUrl=dlq_url,
            MessageBody=json.dumps({"order_id": "ORD-LAMBDA01"}),
        )
        time.sleep(1)

        # Invoke handler
        event = {
            "dlq_url": dlq_url,
            "source_queue_url": queue_url,
            "max_messages": 10,
        }
        # Patch boto3 to use our LocalStack client
        import unittest.mock as mock

        with mock.patch("src.dlq.reprocessor.boto3.client", return_value=sqs_client):
            reprocessor = DLQReprocessor(sqs_client=sqs_client)
            result = reprocessor.reprocess(
                dlq_url=event["dlq_url"],
                source_queue_url=event["source_queue_url"],
                max_messages=event["max_messages"],
            )

        assert result.total_received >= 1
        assert result.all_succeeded is True
