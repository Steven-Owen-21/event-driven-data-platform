"""Unit tests for DLQ alarm notification handler."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest

from src.dlq.notification_handler import (
    extract_queue_name_from_alarm,
    format_alert_message,
    get_dlq_details,
    get_queue_url_from_name,
    handler,
    publish_alert,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def mock_context():
    """Mock Lambda context object."""
    ctx = MagicMock()
    ctx.function_name = "dlq-notification-handler"
    ctx.aws_request_id = "test-request-123"
    return ctx


@pytest.fixture
def cloudwatch_alarm_message() -> dict:
    """CloudWatch alarm message payload as decoded from SNS."""
    return {
        "AlarmName": "ecommerce-orders-dlq-messages-dev",
        "AlarmDescription": "Alarm when messages appear in the orders dead-letter queue",
        "NewStateValue": "ALARM",
        "NewStateReason": "Threshold Crossed: 1 datapoint [3.0 (01/01/24 10:00:00)] was greater than the threshold (0.0).",
        "Trigger": {
            "MetricName": "ApproximateNumberOfMessagesVisible",
            "Namespace": "AWS/SQS",
            "Dimensions": [{"name": "QueueName", "value": "ecommerce-orders-dlq-dev"}],
        },
    }


@pytest.fixture
def sns_event(cloudwatch_alarm_message) -> dict:
    """SNS event wrapping a CloudWatch alarm message."""
    return {
        "Records": [
            {
                "Sns": {
                    "Message": json.dumps(cloudwatch_alarm_message),
                    "Subject": "ALARM: ecommerce-orders-dlq-messages-dev",
                    "TopicArn": "arn:aws:sns:eu-west-2:123456789012:platform-alerts",
                }
            }
        ]
    }


# ---------------------------------------------------------------------------
# Tests: extract_queue_name_from_alarm
# ---------------------------------------------------------------------------


class TestExtractQueueName:
    def test_extracts_from_dimensions_lowercase_keys(self):
        alarm = {"Trigger": {"Dimensions": [{"name": "QueueName", "value": "my-dlq-queue"}]}}
        assert extract_queue_name_from_alarm(alarm) == "my-dlq-queue"

    def test_extracts_from_dimensions_uppercase_keys(self):
        alarm = {"Trigger": {"Dimensions": [{"Name": "QueueName", "Value": "my-dlq-queue-upper"}]}}
        assert extract_queue_name_from_alarm(alarm) == "my-dlq-queue-upper"

    def test_returns_none_when_no_dimensions(self):
        alarm = {"Trigger": {"Dimensions": []}}
        assert extract_queue_name_from_alarm(alarm) is None

    def test_returns_none_when_no_queue_name_dimension(self):
        alarm = {"Trigger": {"Dimensions": [{"name": "OtherDimension", "value": "something"}]}}
        assert extract_queue_name_from_alarm(alarm) is None

    def test_fallback_to_alarm_name_with_dlq_pattern(self):
        alarm = {
            "AlarmName": "platform-orders-dlq-alarm-dev",
            "Trigger": {"Dimensions": []},
        }
        assert extract_queue_name_from_alarm(alarm) == "platform-orders-dlq-alarm-dev"

    def test_returns_none_when_no_trigger(self):
        alarm = {"AlarmName": "some-other-alarm"}
        assert extract_queue_name_from_alarm(alarm) is None


# ---------------------------------------------------------------------------
# Tests: get_queue_url_from_name
# ---------------------------------------------------------------------------


class TestGetQueueUrlFromName:
    def test_returns_url_on_success(self):
        sqs = MagicMock()
        sqs.get_queue_url.return_value = {
            "QueueUrl": "https://sqs.eu-west-2.amazonaws.com/123/my-dlq"
        }
        result = get_queue_url_from_name(sqs, "my-dlq")
        assert result == "https://sqs.eu-west-2.amazonaws.com/123/my-dlq"
        sqs.get_queue_url.assert_called_once_with(QueueName="my-dlq")

    def test_returns_none_when_queue_not_found(self):
        sqs = MagicMock()
        sqs.exceptions.QueueDoesNotExist = type("QueueDoesNotExist", (Exception,), {})
        sqs.get_queue_url.side_effect = sqs.exceptions.QueueDoesNotExist("not found")
        result = get_queue_url_from_name(sqs, "nonexistent-queue")
        assert result is None

    def test_returns_none_on_unexpected_error(self):
        sqs = MagicMock()
        sqs.exceptions.QueueDoesNotExist = type("QueueDoesNotExist", (Exception,), {})
        sqs.get_queue_url.side_effect = RuntimeError("connection failed")
        result = get_queue_url_from_name(sqs, "some-queue")
        assert result is None


# ---------------------------------------------------------------------------
# Tests: get_dlq_details
# ---------------------------------------------------------------------------


class TestGetDlqDetails:
    def test_returns_count_and_sample_message_id(self):
        sqs = MagicMock()
        sqs.get_queue_attributes.return_value = {"Attributes": {"ApproximateNumberOfMessages": "5"}}
        sqs.receive_message.return_value = {
            "Messages": [{"MessageId": "msg-abc-123", "Body": "{}"}]
        }

        result = get_dlq_details(sqs, "https://sqs/my-dlq")
        assert result["message_count"] == 5
        assert result["sample_message_id"] == "msg-abc-123"

    def test_returns_zero_count_when_no_messages(self):
        sqs = MagicMock()
        sqs.get_queue_attributes.return_value = {"Attributes": {"ApproximateNumberOfMessages": "0"}}
        sqs.receive_message.return_value = {"Messages": []}

        result = get_dlq_details(sqs, "https://sqs/my-dlq")
        assert result["message_count"] == 0
        assert result["sample_message_id"] is None

    def test_handles_get_attributes_error(self):
        sqs = MagicMock()
        sqs.get_queue_attributes.side_effect = RuntimeError("timeout")
        sqs.receive_message.return_value = {"Messages": [{"MessageId": "msg-fallback"}]}

        result = get_dlq_details(sqs, "https://sqs/my-dlq")
        assert result["message_count"] == 0
        assert result["sample_message_id"] == "msg-fallback"

    def test_handles_receive_message_error(self):
        sqs = MagicMock()
        sqs.get_queue_attributes.return_value = {"Attributes": {"ApproximateNumberOfMessages": "3"}}
        sqs.receive_message.side_effect = RuntimeError("access denied")

        result = get_dlq_details(sqs, "https://sqs/my-dlq")
        assert result["message_count"] == 3
        assert result["sample_message_id"] is None


# ---------------------------------------------------------------------------
# Tests: format_alert_message
# ---------------------------------------------------------------------------


class TestFormatAlertMessage:
    def test_includes_all_required_fields(self):
        alert = format_alert_message(
            queue_name="orders-dlq",
            message_count=7,
            sample_message_id="msg-999",
            alarm_state="ALARM",
            alarm_reason="Threshold crossed",
        )
        assert alert["alert_type"] == "DLQ_ALARM"
        assert alert["queue_name"] == "orders-dlq"
        assert alert["message_count"] == 7
        assert alert["sample_message_id"] == "msg-999"
        assert alert["alarm_state"] == "ALARM"
        assert alert["alarm_reason"] == "Threshold crossed"
        assert "action_required" in alert

    def test_uses_na_when_no_sample_message(self):
        alert = format_alert_message(
            queue_name="payments-dlq",
            message_count=0,
            sample_message_id=None,
            alarm_state="OK",
            alarm_reason="Returned to normal",
        )
        assert alert["sample_message_id"] == "N/A"


# ---------------------------------------------------------------------------
# Tests: publish_alert
# ---------------------------------------------------------------------------


class TestPublishAlert:
    def test_publishes_successfully(self):
        sns = MagicMock()
        sns.publish.return_value = {"MessageId": "pub-msg-001"}

        alert = {"alert_type": "DLQ_ALARM", "queue_name": "my-dlq", "message_count": 2}
        result = publish_alert(sns, "arn:aws:sns:eu-west-2:123:topic", "my-dlq", alert)

        assert result == "pub-msg-001"
        sns.publish.assert_called_once()
        call_kwargs = sns.publish.call_args[1]
        assert call_kwargs["TopicArn"] == "arn:aws:sns:eu-west-2:123:topic"
        assert "my-dlq" in call_kwargs["Subject"]
        assert json.loads(call_kwargs["Message"]) == alert

    def test_returns_none_on_publish_error(self):
        sns = MagicMock()
        sns.publish.side_effect = RuntimeError("access denied")

        alert = {"alert_type": "DLQ_ALARM", "queue_name": "my-dlq", "message_count": 1}
        result = publish_alert(sns, "arn:aws:sns:eu-west-2:123:topic", "my-dlq", alert)
        assert result is None

    def test_truncates_long_subject(self):
        sns = MagicMock()
        sns.publish.return_value = {"MessageId": "pub-msg-002"}

        long_queue_name = "a" * 150
        alert = {"alert_type": "DLQ_ALARM", "queue_name": long_queue_name, "message_count": 99}
        publish_alert(sns, "arn:aws:sns:eu-west-2:123:topic", long_queue_name, alert)

        call_kwargs = sns.publish.call_args[1]
        assert len(call_kwargs["Subject"]) <= 100


# ---------------------------------------------------------------------------
# Tests: handler (integration-style with mocks)
# ---------------------------------------------------------------------------


class TestHandler:
    @patch("src.dlq.notification_handler._get_sns_client")
    @patch("src.dlq.notification_handler._get_sqs_client")
    @patch.dict("os.environ", {"PLATFORM_ALERTS_TOPIC_ARN": "arn:aws:sns:eu-west-2:123:alerts"})
    def test_processes_alarm_and_publishes_alert(
        self, mock_sqs_factory, mock_sns_factory, sns_event, mock_context
    ):
        mock_sqs = MagicMock()
        mock_sqs.get_queue_url.return_value = {"QueueUrl": "https://sqs/orders-dlq"}
        mock_sqs.get_queue_attributes.return_value = {
            "Attributes": {"ApproximateNumberOfMessages": "3"}
        }
        mock_sqs.receive_message.return_value = {"Messages": [{"MessageId": "sample-msg-id"}]}
        mock_sqs_factory.return_value = mock_sqs

        mock_sns = MagicMock()
        mock_sns.publish.return_value = {"MessageId": "published-msg-id"}
        mock_sns_factory.return_value = mock_sns

        result = handler(sns_event, mock_context)

        assert result["statusCode"] == 200
        body = json.loads(result["body"])
        assert body["results"][0]["status"] == "success"
        assert body["results"][0]["message_id"] == "published-msg-id"

        # Verify SNS was called with correct content
        mock_sns.publish.assert_called_once()
        call_kwargs = mock_sns.publish.call_args[1]
        published_alert = json.loads(call_kwargs["Message"])
        assert published_alert["queue_name"] == "ecommerce-orders-dlq-dev"
        assert published_alert["message_count"] == 3
        assert published_alert["sample_message_id"] == "sample-msg-id"

    @patch("src.dlq.notification_handler._get_sqs_client")
    @patch.dict("os.environ", {"PLATFORM_ALERTS_TOPIC_ARN": ""})
    def test_skips_publish_when_no_topic_configured(
        self, mock_sqs_factory, sns_event, mock_context
    ):
        mock_sqs = MagicMock()
        mock_sqs.get_queue_url.return_value = {"QueueUrl": "https://sqs/dlq"}
        mock_sqs.get_queue_attributes.return_value = {
            "Attributes": {"ApproximateNumberOfMessages": "1"}
        }
        mock_sqs.receive_message.return_value = {"Messages": []}
        mock_sqs_factory.return_value = mock_sqs

        result = handler(sns_event, mock_context)

        body = json.loads(result["body"])
        assert body["results"][0]["status"] == "skipped"

    def test_handles_invalid_json_in_sns_message(self, mock_context):
        event = {"Records": [{"Sns": {"Message": "not-valid-json!!!"}}]}
        result = handler(event, mock_context)
        body = json.loads(result["body"])
        assert body["results"][0]["status"] == "error"
        assert body["results"][0]["reason"] == "invalid_json"

    @patch.dict("os.environ", {"PLATFORM_ALERTS_TOPIC_ARN": "arn:aws:sns:eu-west-2:123:alerts"})
    def test_handles_missing_queue_name(self, mock_context):
        alarm_msg = {
            "AlarmName": "some-other-alarm",
            "NewStateValue": "ALARM",
            "Trigger": {"Dimensions": []},
        }
        event = {"Records": [{"Sns": {"Message": json.dumps(alarm_msg)}}]}
        result = handler(event, mock_context)
        body = json.loads(result["body"])
        assert body["results"][0]["status"] == "error"
        assert body["results"][0]["reason"] == "queue_name_not_found"

    def test_handles_empty_records(self, mock_context):
        event = {"Records": []}
        result = handler(event, mock_context)
        body = json.loads(result["body"])
        assert body["results"] == []
