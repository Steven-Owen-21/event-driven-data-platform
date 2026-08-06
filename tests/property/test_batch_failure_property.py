"""Property test for partial batch failure reporting.

Feature: event-driven-data-platform, Property 3: Partial Batch Failure Reporting

For any SQS batch of messages where a subset of messages fail processing and
the remainder succeed, the Event_Consumer's BatchItemFailures response SHALL
contain exactly the message IDs of the failed messages and no others.

**Validates: Requirements 3.2**
"""

import json
from typing import Any
from unittest.mock import MagicMock

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from src.consumers.base_consumer import BaseEventConsumer
from src.consumers.metrics_emitter import MetricsEmitter
from src.consumers.structured_logger import StructuredLogger

# --- Concrete consumer with predetermined failure map ---


class PredeterminedConsumer(BaseEventConsumer):
    """Consumer that fails or succeeds based on a predetermined mapping.

    The mapping is a dict of message_id -> should_fail (bool).
    Messages whose IDs map to True will raise an exception.
    """

    def __init__(
        self,
        failure_map: dict[str, bool],
        metrics_emitter: MetricsEmitter,
        logger: StructuredLogger,
    ):
        super().__init__(metrics_emitter=metrics_emitter, logger=logger)
        self._failure_map = failure_map

    def process_message(self, body: dict[str, Any], record: dict[str, Any]) -> Any:
        message_id = record.get("messageId", "")
        if self._failure_map.get(message_id, False):
            raise RuntimeError(f"Predetermined failure for message {message_id}")
        return {"status": "processed"}


# --- Strategies ---


@st.composite
def sqs_batch_with_failure_map(draw: st.DrawFn) -> tuple[dict[str, Any], set[str]]:
    """Generate a random SQS batch event with a predetermined failure map.

    Returns:
        A tuple of (sqs_event, expected_failed_message_ids).
        The SQS event has between 1 and 20 messages.
        Each message randomly succeeds or fails.
    """
    batch_size = draw(st.integers(min_value=1, max_value=20))

    records = []
    expected_failures: set[str] = set()

    for i in range(batch_size):
        message_id = f"msg-{i:04d}"
        should_fail = draw(st.booleans())

        body = {
            "order_id": f"ORD-{i:04d}",
            "event_type": "order.placed",
        }

        record = {
            "messageId": message_id,
            "body": json.dumps(body),
            "receiptHandle": f"receipt-{message_id}",
            "attributes": {},
            "messageAttributes": {},
        }
        records.append(record)

        if should_fail:
            expected_failures.add(message_id)

    sqs_event = {"Records": records}
    return sqs_event, expected_failures


# --- Property Test ---


@pytest.mark.property
@settings(max_examples=50)
@given(data=sqs_batch_with_failure_map())
def test_batch_item_failures_contains_exactly_failed_message_ids(
    data: tuple[dict[str, Any], set[str]],
) -> None:
    """BatchItemFailures contains exactly the failed message IDs and no others.

    For any SQS batch where a random subset of messages are predetermined to fail,
    the consumer's response must report exactly those failed message IDs.

    **Validates: Requirements 3.2**
    """
    sqs_event, expected_failures = data

    # Build the failure map from the expected failures set
    failure_map: dict[str, bool] = {}
    for record in sqs_event["Records"]:
        msg_id = record["messageId"]
        failure_map[msg_id] = msg_id in expected_failures

    # Create mocked dependencies
    mock_metrics = MagicMock(spec=MetricsEmitter)
    mock_metrics.flush.return_value = 0
    mock_logger = MagicMock(spec=StructuredLogger)
    mock_logger.request_id = ""

    # Create consumer with the predetermined failure map
    consumer = PredeterminedConsumer(
        failure_map=failure_map,
        metrics_emitter=mock_metrics,
        logger=mock_logger,
    )

    # Process the batch
    result = consumer.handle_batch(sqs_event)

    # Extract reported failure IDs
    reported_failures = {item["itemIdentifier"] for item in result["batchItemFailures"]}

    # Property: reported failures == expected failures (exact match)
    assert reported_failures == expected_failures, (
        f"Mismatch: expected failures {expected_failures}, "
        f"got reported failures {reported_failures}"
    )
