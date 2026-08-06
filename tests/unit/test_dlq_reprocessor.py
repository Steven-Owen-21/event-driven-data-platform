"""Unit tests for the DLQ Reprocessor module.

Tests cover:
- Reading messages from DLQ and republishing to source queue
- Successful deletion from DLQ after republish
- Error handling when send fails (message preserved in DLQ)
- Error handling when delete fails (duplicate possible, no data loss)
- Empty DLQ handling
- Message attribute preservation
- Lambda handler for manual invocation
- Lambda handler for SQS event source
"""

from unittest.mock import MagicMock, patch

import pytest

from src.dlq.reprocessor import DLQReprocessor, ReprocessResult, handler

DLQ_URL = "https://sqs.eu-west-2.amazonaws.com/123456789/orders-dlq"
SOURCE_QUEUE_URL = "https://sqs.eu-west-2.amazonaws.com/123456789/orders"


@pytest.fixture
def mock_sqs_client():
    """Create a mock SQS client."""
    return MagicMock()


@pytest.fixture
def reprocessor(mock_sqs_client):
    """Create a DLQReprocessor with a mock SQS client."""
    return DLQReprocessor(sqs_client=mock_sqs_client)


def _make_message(message_id: str, body: str, attributes: dict | None = None) -> dict:
    """Helper to build an SQS message dict."""
    msg = {
        "MessageId": message_id,
        "ReceiptHandle": f"receipt-{message_id}",
        "Body": body,
    }
    if attributes:
        msg["MessageAttributes"] = attributes
    return msg


class TestReprocessResult:
    """Tests for the ReprocessResult dataclass."""

    def test_all_succeeded_when_no_failures(self):
        result = ReprocessResult(total_received=3, successful=3, failed=0)
        assert result.all_succeeded is True

    def test_all_succeeded_false_when_failures_exist(self):
        result = ReprocessResult(total_received=3, successful=2, failed=1)
        assert result.all_succeeded is False

    def test_all_succeeded_false_when_no_messages(self):
        result = ReprocessResult(total_received=0, successful=0, failed=0)
        assert result.all_succeeded is False

    def test_defaults(self):
        result = ReprocessResult()
        assert result.total_received == 0
        assert result.successful == 0
        assert result.failed == 0
        assert result.failed_message_ids == []


class TestDLQReprocessor:
    """Tests for the DLQReprocessor.reprocess method."""

    def test_reprocess_empty_dlq(self, reprocessor, mock_sqs_client):
        """When DLQ has no messages, result shows zero received."""
        mock_sqs_client.receive_message.return_value = {"Messages": []}

        result = reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL)

        assert result.total_received == 0
        assert result.successful == 0
        assert result.failed == 0
        mock_sqs_client.send_message.assert_not_called()
        mock_sqs_client.delete_message.assert_not_called()

    def test_reprocess_no_messages_key(self, reprocessor, mock_sqs_client):
        """When response has no Messages key, treat as empty."""
        mock_sqs_client.receive_message.return_value = {}

        result = reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL)

        assert result.total_received == 0
        assert result.successful == 0

    def test_reprocess_single_message_success(self, reprocessor, mock_sqs_client):
        """Single message should be sent to source queue and deleted from DLQ."""
        message = _make_message("msg-001", '{"order_id": "ORD-ABC12345"}')
        mock_sqs_client.receive_message.return_value = {"Messages": [message]}
        mock_sqs_client.send_message.return_value = {"MessageId": "new-msg-001"}

        result = reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL)

        assert result.total_received == 1
        assert result.successful == 1
        assert result.failed == 0
        assert result.all_succeeded is True

        # Verify send was called with correct params
        mock_sqs_client.send_message.assert_called_once_with(
            QueueUrl=SOURCE_QUEUE_URL,
            MessageBody='{"order_id": "ORD-ABC12345"}',
        )

        # Verify delete was called
        mock_sqs_client.delete_message.assert_called_once_with(
            QueueUrl=DLQ_URL,
            ReceiptHandle="receipt-msg-001",
        )

    def test_reprocess_multiple_messages(self, reprocessor, mock_sqs_client):
        """Multiple messages should each be sent and deleted individually."""
        messages = [
            _make_message("msg-001", '{"order": "1"}'),
            _make_message("msg-002", '{"order": "2"}'),
            _make_message("msg-003", '{"order": "3"}'),
        ]
        mock_sqs_client.receive_message.return_value = {"Messages": messages}
        mock_sqs_client.send_message.return_value = {"MessageId": "new-id"}

        result = reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL)

        assert result.total_received == 3
        assert result.successful == 3
        assert result.failed == 0
        assert mock_sqs_client.send_message.call_count == 3
        assert mock_sqs_client.delete_message.call_count == 3

    def test_reprocess_send_failure_preserves_message(self, reprocessor, mock_sqs_client):
        """When send fails, message must NOT be deleted from DLQ."""
        message = _make_message("msg-001", '{"order": "1"}')
        mock_sqs_client.receive_message.return_value = {"Messages": [message]}
        mock_sqs_client.send_message.side_effect = Exception("Connection timeout")

        result = reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL)

        assert result.total_received == 1
        assert result.successful == 0
        assert result.failed == 1
        assert "msg-001" in result.failed_message_ids

        # Critical: delete must NOT have been called
        mock_sqs_client.delete_message.assert_not_called()

    def test_reprocess_delete_failure_counts_as_success(self, reprocessor, mock_sqs_client):
        """When delete fails after successful send, count as success (avoids data loss)."""
        message = _make_message("msg-001", '{"order": "1"}')
        mock_sqs_client.receive_message.return_value = {"Messages": [message]}
        mock_sqs_client.send_message.return_value = {"MessageId": "new-id"}
        mock_sqs_client.delete_message.side_effect = Exception("Access denied")

        result = reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL)

        # Message reached source queue, so it's a success
        assert result.total_received == 1
        assert result.successful == 1
        assert result.failed == 0

    def test_reprocess_partial_failure(self, reprocessor, mock_sqs_client):
        """Mixed success/failure across a batch is tracked correctly."""
        messages = [
            _make_message("msg-001", '{"order": "1"}'),
            _make_message("msg-002", '{"order": "2"}'),
            _make_message("msg-003", '{"order": "3"}'),
        ]
        mock_sqs_client.receive_message.return_value = {"Messages": messages}

        # Second send fails
        mock_sqs_client.send_message.side_effect = [
            {"MessageId": "new-001"},
            Exception("Service unavailable"),
            {"MessageId": "new-003"},
        ]

        result = reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL)

        assert result.total_received == 3
        assert result.successful == 2
        assert result.failed == 1
        assert "msg-002" in result.failed_message_ids

        # Delete should have been called for msg-001 and msg-003 only
        assert mock_sqs_client.delete_message.call_count == 2

    def test_reprocess_preserves_message_attributes(self, reprocessor, mock_sqs_client):
        """Message attributes should be forwarded to the source queue."""
        attributes = {
            "EventType": {
                "DataType": "String",
                "StringValue": "order.placed",
            }
        }
        message = _make_message("msg-001", '{"order": "1"}', attributes=attributes)
        mock_sqs_client.receive_message.return_value = {"Messages": [message]}
        mock_sqs_client.send_message.return_value = {"MessageId": "new-id"}

        reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL)

        mock_sqs_client.send_message.assert_called_once_with(
            QueueUrl=SOURCE_QUEUE_URL,
            MessageBody='{"order": "1"}',
            MessageAttributes=attributes,
        )

    def test_reprocess_receive_failure(self, reprocessor, mock_sqs_client):
        """When receive_message fails, return empty result gracefully."""
        mock_sqs_client.receive_message.side_effect = Exception("Network error")

        result = reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL)

        assert result.total_received == 0
        assert result.successful == 0
        assert result.failed == 0

    def test_reprocess_max_messages_clamped(self, reprocessor, mock_sqs_client):
        """max_messages should be clamped between 1 and 10."""
        mock_sqs_client.receive_message.return_value = {"Messages": []}

        # Above 10 should be clamped to 10
        reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL, max_messages=50)
        call_args = mock_sqs_client.receive_message.call_args
        assert call_args.kwargs["MaxNumberOfMessages"] == 10

        # Below 1 should be clamped to 1
        reprocessor.reprocess(DLQ_URL, SOURCE_QUEUE_URL, max_messages=0)
        call_args = mock_sqs_client.receive_message.call_args
        assert call_args.kwargs["MaxNumberOfMessages"] == 1


class TestLambdaHandler:
    """Tests for the Lambda handler function."""

    @patch("src.dlq.reprocessor.DLQReprocessor")
    def test_handler_manual_invocation(self, mock_reprocessor_cls):
        """Manual invocation with dlq_url and source_queue_url."""
        mock_instance = MagicMock()
        mock_instance.reprocess.return_value = ReprocessResult(
            total_received=5,
            successful=4,
            failed=1,
            failed_message_ids=["msg-003"],
        )
        mock_reprocessor_cls.return_value = mock_instance

        event = {
            "dlq_url": DLQ_URL,
            "source_queue_url": SOURCE_QUEUE_URL,
            "max_messages": 5,
        }

        result = handler(event, None)

        assert result["statusCode"] == 200
        assert result["body"]["total_received"] == 5
        assert result["body"]["successful"] == 4
        assert result["body"]["failed"] == 1
        assert result["body"]["failed_message_ids"] == ["msg-003"]
        assert result["body"]["all_succeeded"] is False

        mock_instance.reprocess.assert_called_once_with(
            dlq_url=DLQ_URL,
            source_queue_url=SOURCE_QUEUE_URL,
            max_messages=5,
        )

    @patch("src.dlq.reprocessor.DLQReprocessor")
    def test_handler_sqs_event_source(self, mock_reprocessor_cls):
        """SQS event source with Records and source_queue_url."""
        mock_instance = MagicMock()
        mock_instance._sqs = MagicMock()
        mock_instance._sqs.send_message.return_value = {"MessageId": "new-id"}
        mock_reprocessor_cls.return_value = mock_instance

        event = {
            "source_queue_url": SOURCE_QUEUE_URL,
            "Records": [
                {
                    "messageId": "msg-001",
                    "body": '{"order_id": "ORD-ABC12345"}',
                },
                {
                    "messageId": "msg-002",
                    "body": '{"order_id": "ORD-DEF67890"}',
                },
            ],
        }

        result = handler(event, None)

        assert result["statusCode"] == 200
        assert result["body"]["total_received"] == 2
        assert result["body"]["successful"] == 2
        assert result["body"]["failed"] == 0

    @patch("src.dlq.reprocessor.DLQReprocessor")
    def test_handler_sqs_event_source_missing_source_url(self, mock_reprocessor_cls):
        """SQS event without source_queue_url should return 400."""
        mock_reprocessor_cls.return_value = MagicMock()

        event = {
            "Records": [
                {"messageId": "msg-001", "body": "test"},
            ],
        }

        result = handler(event, None)

        assert result["statusCode"] == 400
        assert "source_queue_url" in result["body"]["error"]

    @patch("src.dlq.reprocessor.DLQReprocessor")
    def test_handler_invalid_event(self, mock_reprocessor_cls):
        """Invalid event format should return 400."""
        mock_reprocessor_cls.return_value = MagicMock()

        event = {"unknown_key": "value"}

        result = handler(event, None)

        assert result["statusCode"] == 400
        assert "Invalid event format" in result["body"]["error"]
