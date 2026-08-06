"""Integration tests for Kinesis → aggregation → DynamoDB pipeline.

Tests the real-time streaming flow: putting records to Kinesis, processing
them with the StreamAggregator, and verifying aggregated results in DynamoDB.

Runs against LocalStack (http://localhost:4566).

Requirements: 10.5, 12.6
"""

import base64
import json
import time
import uuid
from datetime import UTC, datetime

import pytest

from src.streaming.aggregator import StreamAggregator

pytestmark = pytest.mark.integration


def _encode_kinesis_record(payload: dict) -> dict:
    """Create a Kinesis record dict with base64-encoded data."""
    data = base64.b64encode(json.dumps(payload).encode("utf-8")).decode("utf-8")
    return {
        "kinesis": {
            "data": data,
            "sequenceNumber": str(uuid.uuid4().int)[:20],
            "partitionKey": payload.get("order_id", "default"),
        },
        "eventID": f"shardId-000000000000:{uuid.uuid4().hex}",
    }


def _make_order_records(count: int, base_timestamp: datetime | None = None) -> list[dict]:
    """Generate a list of encoded Kinesis order records."""
    ts = base_timestamp or datetime.now(UTC)
    records = []
    for i in range(count):
        payload = {
            "order_id": f"ORD-{uuid.uuid4().hex[:8].upper()}",
            "total_value": 10.0 + (i * 5.0),
            "timestamp": ts.isoformat(),
        }
        records.append(_encode_kinesis_record(payload))
    return records


class TestKinesisStreamProducer:
    """Test putting records to Kinesis and reading them back."""

    def test_put_records_to_kinesis_stream(self, kinesis_client, kinesis_stream):
        """Records can be put to and read from a Kinesis stream."""
        # Put records to the stream
        records = [
            {
                "Data": json.dumps(
                    {
                        "order_id": f"ORD-{uuid.uuid4().hex[:8].upper()}",
                        "total_value": 42.50,
                        "timestamp": datetime.now(UTC).isoformat(),
                    }
                ).encode("utf-8"),
                "PartitionKey": "test-partition",
            }
            for _ in range(3)
        ]

        response = kinesis_client.put_records(StreamName=kinesis_stream, Records=records)
        assert response["FailedRecordCount"] == 0
        assert len(response["Records"]) == 3

    def test_get_records_from_kinesis_stream(self, kinesis_client, kinesis_stream):
        """Records put to Kinesis can be retrieved via shard iterator."""
        # Put a record
        order_payload = {
            "order_id": "ORD-GETTEST01",
            "total_value": 99.99,
            "timestamp": datetime.now(UTC).isoformat(),
        }
        kinesis_client.put_record(
            StreamName=kinesis_stream,
            Data=json.dumps(order_payload).encode("utf-8"),
            PartitionKey="test-key",
        )

        # Get shard iterator
        shards = kinesis_client.list_shards(StreamName=kinesis_stream)
        shard_id = shards["Shards"][0]["ShardId"]
        iterator_response = kinesis_client.get_shard_iterator(
            StreamName=kinesis_stream,
            ShardId=shard_id,
            ShardIteratorType="TRIM_HORIZON",
        )

        # Read records
        records_response = kinesis_client.get_records(
            ShardIterator=iterator_response["ShardIterator"], Limit=10
        )
        records = records_response["Records"]
        assert len(records) >= 1

        # Verify data content
        record_data = json.loads(records[0]["Data"])
        assert record_data["order_id"] == "ORD-GETTEST01"
        assert record_data["total_value"] == 99.99


class TestStreamAggregation:
    """Test the StreamAggregator processing and DynamoDB writes."""

    def test_aggregator_processes_batch_and_writes_to_dynamodb(
        self, dynamodb_resource, dynamodb_metrics_table
    ):
        """StreamAggregator computes window metrics and writes to DynamoDB."""
        aggregator = StreamAggregator(
            metrics_table=dynamodb_metrics_table,
            window_sizes=[1, 5],
            dynamodb_resource=dynamodb_resource,
        )

        # Create sample Kinesis records
        records = _make_order_records(5)

        result = aggregator.process_batch(records)

        assert result.records_processed == 5
        assert result.records_skipped == 0
        assert len(result.windows) >= 2  # At least 1-min and 5-min windows

        # Verify DynamoDB has the metrics
        table = dynamodb_resource.Table(dynamodb_metrics_table)
        scan_response = table.scan()
        items = scan_response["Items"]

        # Should have at least 3 metrics per window (order_count, total_revenue, avg)
        assert len(items) >= 6

        # Verify metric structure
        metric_types = {item["metric_type"] for item in items}
        assert "order_count" in metric_types
        assert "total_revenue" in metric_types
        assert "average_order_value" in metric_types

    def test_aggregator_computes_correct_totals(self, dynamodb_resource, dynamodb_metrics_table):
        """Aggregation values are mathematically correct."""
        aggregator = StreamAggregator(
            metrics_table=dynamodb_metrics_table,
            window_sizes=[1],
            dynamodb_resource=dynamodb_resource,
        )

        # Create records with known values
        now = datetime.now(UTC)
        records = []
        values = [100.0, 200.0, 300.0]
        for value in values:
            payload = {
                "order_id": f"ORD-{uuid.uuid4().hex[:8].upper()}",
                "total_value": value,
                "timestamp": now.isoformat(),
            }
            records.append(_encode_kinesis_record(payload))

        result = aggregator.process_batch(records)

        # Find the 1-min window
        one_min_windows = [w for w in result.windows if w.window_size_minutes == 1]
        assert len(one_min_windows) == 1

        window = one_min_windows[0]
        assert window.order_count == 3
        assert abs(window.total_revenue - 600.0) < 0.01
        assert abs(window.average_order_value - 200.0) < 0.01

    def test_aggregator_handles_poisoned_records(self, dynamodb_resource, dynamodb_metrics_table):
        """Poisoned (malformed) records are skipped without stopping processing."""
        aggregator = StreamAggregator(
            metrics_table=dynamodb_metrics_table,
            window_sizes=[1],
            dynamodb_resource=dynamodb_resource,
        )

        # Mix valid and invalid records
        valid_records = _make_order_records(2)
        poisoned_record = {
            "kinesis": {
                "data": base64.b64encode(b"not-valid-json{{{").decode("utf-8"),
                "sequenceNumber": "12345",
                "partitionKey": "bad-key",
            },
            "eventID": "poisoned-event-id",
        }

        all_records = [valid_records[0], poisoned_record, valid_records[1]]
        result = aggregator.process_batch(all_records)

        assert result.records_processed == 2
        assert result.records_skipped == 1

    def test_dynamodb_items_have_ttl(self, dynamodb_resource, dynamodb_metrics_table):
        """Aggregated metrics in DynamoDB have TTL set for 24-hour expiry."""
        aggregator = StreamAggregator(
            metrics_table=dynamodb_metrics_table,
            window_sizes=[1],
            dynamodb_resource=dynamodb_resource,
        )

        records = _make_order_records(1)
        aggregator.process_batch(records)

        # Verify TTL attribute exists on items
        table = dynamodb_resource.Table(dynamodb_metrics_table)
        scan_response = table.scan()
        items = scan_response["Items"]

        for item in items:
            assert "ttl" in item
            # TTL should be ~24 hours from now
            now_epoch = int(time.time())
            ttl_value = int(item["ttl"])
            assert ttl_value > now_epoch  # TTL is in the future
            assert ttl_value < now_epoch + (25 * 60 * 60)  # Less than 25 hours


class TestKinesisToAggregationEndToEnd:
    """End-to-end test: Kinesis → StreamAggregator → DynamoDB."""

    def test_full_pipeline_kinesis_to_dynamodb(
        self, kinesis_client, kinesis_stream, dynamodb_resource, dynamodb_metrics_table
    ):
        """Full pipeline: put to Kinesis, read, aggregate, write to DynamoDB."""
        # Step 1: Put records to Kinesis
        order_payloads = [
            {
                "order_id": f"ORD-E2E{i:03d}",
                "total_value": float(50 + i * 25),
                "timestamp": datetime.now(UTC).isoformat(),
            }
            for i in range(4)
        ]
        for payload in order_payloads:
            kinesis_client.put_record(
                StreamName=kinesis_stream,
                Data=json.dumps(payload).encode("utf-8"),
                PartitionKey=payload["order_id"],
            )

        # Step 2: Read records from Kinesis
        shards = kinesis_client.list_shards(StreamName=kinesis_stream)
        shard_id = shards["Shards"][0]["ShardId"]
        iterator_response = kinesis_client.get_shard_iterator(
            StreamName=kinesis_stream,
            ShardId=shard_id,
            ShardIteratorType="TRIM_HORIZON",
        )

        time.sleep(1)  # Allow propagation

        records_response = kinesis_client.get_records(
            ShardIterator=iterator_response["ShardIterator"], Limit=100
        )
        raw_records = records_response["Records"]

        # Step 3: Transform to aggregator format (simulate Lambda event source mapping)
        aggregator_records = []
        for raw in raw_records:
            aggregator_records.append(
                {
                    "kinesis": {
                        "data": base64.b64encode(raw["Data"]).decode("utf-8"),
                        "sequenceNumber": raw["SequenceNumber"],
                        "partitionKey": raw["PartitionKey"],
                    },
                    "eventID": f"event-{uuid.uuid4().hex[:8]}",
                }
            )

        # Step 4: Process through aggregator
        aggregator = StreamAggregator(
            metrics_table=dynamodb_metrics_table,
            window_sizes=[1, 5],
            dynamodb_resource=dynamodb_resource,
        )
        result = aggregator.process_batch(aggregator_records)

        assert result.records_processed == len(raw_records)
        assert result.records_skipped == 0

        # Step 5: Verify DynamoDB contains aggregated metrics
        table = dynamodb_resource.Table(dynamodb_metrics_table)
        scan_response = table.scan()
        items = scan_response["Items"]
        assert len(items) > 0

        # Verify revenue totals for order_count entries
        count_items = [i for i in items if i["metric_type"] == "order_count"]
        total_count = sum(int(i["value"]) for i in count_items)
        assert total_count >= len(raw_records)  # At least one window per size
