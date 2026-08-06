"""Shared fixtures for integration tests running against LocalStack.

Provides boto3 clients configured to hit LocalStack endpoint (http://localhost:4566),
plus resource provisioning/teardown for EventBridge, SQS, S3, DynamoDB, Kinesis,
and Step Functions.

Requirements: 10.5, 12.6
"""

import contextlib
import json
import uuid
from datetime import UTC, datetime

import boto3
import pytest

# LocalStack endpoint configuration
LOCALSTACK_ENDPOINT = "http://localhost:4566"
AWS_REGION = "eu-west-2"
FAKE_CREDENTIALS = {
    "aws_access_key_id": "test",
    "aws_secret_access_key": "test",
    "region_name": AWS_REGION,
}


def _make_client(service_name: str):
    """Create a boto3 client pointed at LocalStack."""
    return boto3.client(
        service_name,
        endpoint_url=LOCALSTACK_ENDPOINT,
        **FAKE_CREDENTIALS,
    )


def _make_resource(service_name: str):
    """Create a boto3 resource pointed at LocalStack."""
    return boto3.resource(
        service_name,
        endpoint_url=LOCALSTACK_ENDPOINT,
        **FAKE_CREDENTIALS,
    )


# ──────────────────────────────────────────────────────────────────
# Core client fixtures
# ──────────────────────────────────────────────────────────────────


@pytest.fixture
def eventbridge_client():
    """Boto3 EventBridge client configured for LocalStack."""
    return _make_client("events")


@pytest.fixture
def sqs_client():
    """Boto3 SQS client configured for LocalStack."""
    return _make_client("sqs")


@pytest.fixture
def s3_client():
    """Boto3 S3 client configured for LocalStack."""
    return _make_client("s3")


@pytest.fixture
def dynamodb_resource():
    """Boto3 DynamoDB resource configured for LocalStack."""
    return _make_resource("dynamodb")


@pytest.fixture
def dynamodb_client():
    """Boto3 DynamoDB client configured for LocalStack."""
    return _make_client("dynamodb")


@pytest.fixture
def kinesis_client():
    """Boto3 Kinesis client configured for LocalStack."""
    return _make_client("kinesis")


@pytest.fixture
def stepfunctions_client():
    """Boto3 Step Functions client configured for LocalStack."""
    return _make_client("stepfunctions")


@pytest.fixture
def cloudwatch_client():
    """Boto3 CloudWatch client configured for LocalStack."""
    return _make_client("cloudwatch")


# ──────────────────────────────────────────────────────────────────
# Resource provisioning fixtures
# ──────────────────────────────────────────────────────────────────


@pytest.fixture
def event_bus(eventbridge_client):
    """Create and teardown an EventBridge custom event bus."""
    bus_name = f"test-ecommerce-{uuid.uuid4().hex[:8]}"
    eventbridge_client.create_event_bus(Name=bus_name)
    yield bus_name
    try:
        # Remove all rules before deleting bus
        rules = eventbridge_client.list_rules(EventBusName=bus_name).get("Rules", [])
        for rule in rules:
            targets = eventbridge_client.list_targets_by_rule(
                Rule=rule["Name"], EventBusName=bus_name
            ).get("Targets", [])
            if targets:
                eventbridge_client.remove_targets(
                    Rule=rule["Name"],
                    EventBusName=bus_name,
                    Ids=[t["Id"] for t in targets],
                )
            eventbridge_client.delete_rule(Name=rule["Name"], EventBusName=bus_name)
        eventbridge_client.delete_event_bus(Name=bus_name)
    except Exception:
        pass


@pytest.fixture
def sqs_queue(sqs_client):
    """Create and teardown an SQS queue."""
    queue_name = f"test-orders-{uuid.uuid4().hex[:8]}"
    response = sqs_client.create_queue(
        QueueName=queue_name,
        Attributes={
            "VisibilityTimeout": "60",
            "MessageRetentionPeriod": "1209600",
        },
    )
    queue_url = response["QueueUrl"]
    yield queue_url
    with contextlib.suppress(Exception):
        sqs_client.delete_queue(QueueUrl=queue_url)


@pytest.fixture
def sqs_queue_with_dlq(sqs_client):
    """Create an SQS queue with an associated DLQ."""
    suffix = uuid.uuid4().hex[:8]
    # Create DLQ
    dlq_name = f"test-orders-dlq-{suffix}"
    dlq_response = sqs_client.create_queue(QueueName=dlq_name)
    dlq_url = dlq_response["QueueUrl"]
    dlq_arn = sqs_client.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]

    # Create source queue with redrive policy
    queue_name = f"test-orders-{suffix}"
    queue_response = sqs_client.create_queue(
        QueueName=queue_name,
        Attributes={
            "VisibilityTimeout": "1",
            "MessageRetentionPeriod": "1209600",
            "RedrivePolicy": json.dumps(
                {
                    "deadLetterTargetArn": dlq_arn,
                    "maxReceiveCount": "2",
                }
            ),
        },
    )
    queue_url = queue_response["QueueUrl"]

    yield {"queue_url": queue_url, "dlq_url": dlq_url, "dlq_arn": dlq_arn}

    try:
        sqs_client.delete_queue(QueueUrl=queue_url)
        sqs_client.delete_queue(QueueUrl=dlq_url)
    except Exception:
        pass


@pytest.fixture
def s3_bucket(s3_client):
    """Create and teardown an S3 bucket."""
    bucket_name = f"test-data-lake-{uuid.uuid4().hex[:8]}"
    s3_client.create_bucket(
        Bucket=bucket_name,
        CreateBucketConfiguration={"LocationConstraint": AWS_REGION},
    )
    yield bucket_name
    try:
        # Delete all objects first
        response = s3_client.list_objects_v2(Bucket=bucket_name)
        for obj in response.get("Contents", []):
            s3_client.delete_object(Bucket=bucket_name, Key=obj["Key"])
        s3_client.delete_bucket(Bucket=bucket_name)
    except Exception:
        pass


@pytest.fixture
def dynamodb_metrics_table(dynamodb_resource):
    """Create and teardown a DynamoDB table for real-time metrics."""
    table_name = f"test-metrics-{uuid.uuid4().hex[:8]}"
    table = dynamodb_resource.create_table(
        TableName=table_name,
        KeySchema=[
            {"AttributeName": "window_key", "KeyType": "HASH"},
            {"AttributeName": "metric_type", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "window_key", "AttributeType": "S"},
            {"AttributeName": "metric_type", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )
    table.meta.client.get_waiter("table_exists").wait(TableName=table_name)
    yield table_name
    with contextlib.suppress(Exception):
        table.delete()


@pytest.fixture
def kinesis_stream(kinesis_client):
    """Create and teardown a Kinesis data stream."""
    stream_name = f"test-orders-stream-{uuid.uuid4().hex[:8]}"
    kinesis_client.create_stream(StreamName=stream_name, ShardCount=1)
    # Wait for stream to become active
    waiter = kinesis_client.get_waiter("stream_exists")
    waiter.wait(StreamName=stream_name)
    yield stream_name
    with contextlib.suppress(Exception):
        kinesis_client.delete_stream(StreamName=stream_name)


# ──────────────────────────────────────────────────────────────────
# Helper data factories
# ──────────────────────────────────────────────────────────────────


@pytest.fixture
def sample_order_event():
    """Return a valid order.placed event payload."""
    return {
        "order_id": f"ORD-{uuid.uuid4().hex[:8].upper()}",
        "customer_id": f"CUS-{uuid.uuid4().hex[:8].upper()}",
        "customer_tier": "gold",
        "items": [
            {
                "product_id": "PROD-001",
                "product_name": "Craft IPA",
                "category": "beer",
                "quantity": 2,
                "unit_price": 4.50,
            }
        ],
        "total_value": 9.00,
        "currency": "GBP",
        "timestamp": datetime.now(UTC).isoformat(),
        "source_region": "eu-west-2",
    }


@pytest.fixture
def sample_payment_event():
    """Return a valid payment.processed event payload."""
    return {
        "payment_id": f"PAY-{uuid.uuid4().hex[:8].upper()}",
        "order_id": f"ORD-{uuid.uuid4().hex[:8].upper()}",
        "amount": 9.00,
        "currency": "GBP",
        "payment_method": "card",
        "status": "confirmed",
        "timestamp": datetime.now(UTC).isoformat(),
    }
