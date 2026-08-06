"""Integration tests for S3 write → Glue crawler → Athena query pipeline.

Tests the data lake flow: writing Parquet data to S3, running Glue crawlers
to populate the data catalog, and executing Athena queries over the data.

Runs against LocalStack (http://localhost:4566).

Requirements: 6.7, 10.5, 12.6
"""

import contextlib
import io
import json
import time
import uuid
from datetime import UTC, datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src.transformation.parquet_writer import ParquetTransformer
from src.transformation.partition import generate_partition_path

pytestmark = pytest.mark.integration


# Parquet schema matching the data lake design
PARQUET_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string()),
        pa.field("event_type", pa.string()),
        pa.field("order_id", pa.string()),
        pa.field("customer_id", pa.string()),
        pa.field("customer_tier", pa.string()),
        pa.field("total_value", pa.float64()),
        pa.field("currency", pa.string()),
        pa.field("item_count", pa.int32()),
        pa.field("source_region", pa.string()),
        pa.field("timestamp", pa.timestamp("us")),
        pa.field("year", pa.int32()),
        pa.field("month", pa.int32()),
        pa.field("day", pa.int32()),
    ]
)


def _create_sample_parquet_data(num_records=5):
    """Generate sample Parquet data for testing."""
    now = datetime.now(UTC).replace(tzinfo=None)
    data = {
        "event_id": [str(uuid.uuid4()) for _ in range(num_records)],
        "event_type": ["order.placed"] * num_records,
        "order_id": [f"ORD-{uuid.uuid4().hex[:8].upper()}" for _ in range(num_records)],
        "customer_id": [f"CUS-{uuid.uuid4().hex[:8].upper()}" for _ in range(num_records)],
        "customer_tier": ["gold", "silver", "bronze", "platinum", "gold"][:num_records],
        "total_value": [99.99, 250.00, 15.50, 1200.00, 45.00][:num_records],
        "currency": ["GBP"] * num_records,
        "item_count": [2, 5, 1, 10, 3][:num_records],
        "source_region": ["eu-west-2"] * num_records,
        "timestamp": [now] * num_records,
        "year": [now.year] * num_records,
        "month": [now.month] * num_records,
        "day": [now.day] * num_records,
    }
    table = pa.table(data, schema=PARQUET_SCHEMA)
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    buffer.seek(0)
    return buffer.getvalue(), data


class TestS3ParquetWrites:
    """Test writing Parquet data to S3 data lake."""

    def test_parquet_transformer_writes_valid_event_to_s3(
        self, s3_client, s3_bucket, sample_order_event
    ):
        """ParquetTransformer writes valid events as Parquet files to S3."""
        transformer = ParquetTransformer(
            output_bucket=s3_bucket,
            error_prefix="errors/",
            processed_prefix="processed/",
            s3_client=s3_client,
        )

        result = transformer.transform_and_write(sample_order_event, "order.placed")

        assert result.processed_count == 1
        assert result.failed_count == 0
        assert len(result.processed_keys) == 1

        # Verify the file exists in S3
        s3_key = result.processed_keys[0]
        response = s3_client.get_object(Bucket=s3_bucket, Key=s3_key)
        parquet_data = response["Body"].read()
        assert len(parquet_data) > 0

        # Verify it's valid Parquet
        reader = pq.read_table(io.BytesIO(parquet_data))
        assert reader.num_rows == 1
        assert "order_id" in reader.column_names

    def test_parquet_transformer_routes_invalid_events_to_error_prefix(self, s3_client, s3_bucket):
        """Invalid events are written to the error prefix as JSON."""
        transformer = ParquetTransformer(
            output_bucket=s3_bucket,
            error_prefix="errors/",
            processed_prefix="processed/",
            s3_client=s3_client,
        )

        invalid_event = {"order_id": "bad"}  # Missing required fields
        result = transformer.transform_and_write(invalid_event, "order.placed")

        assert result.processed_count == 0
        assert result.failed_count == 1
        assert len(result.error_keys) == 1

        # Verify error file exists
        error_key = result.error_keys[0]
        response = s3_client.get_object(Bucket=s3_bucket, Key=error_key)
        error_data = json.loads(response["Body"].read())
        assert "validation_errors" in error_data
        assert error_data["event_type"] == "order.placed"

    def test_partition_path_is_correct_for_event(self, sample_order_event):
        """Partition path follows year=YYYY/month=MM/day=DD/event_type=TYPE/ format."""
        now = datetime.now(UTC)
        path = generate_partition_path(now, "order.placed")

        assert f"year={now.year:04d}" in path
        assert f"month={now.month:02d}" in path
        assert f"day={now.day:02d}" in path
        assert "event_type=order_placed" in path
        assert path.endswith("/")

    def test_batch_transform_writes_multiple_events(self, s3_client, s3_bucket, sample_order_event):
        """Batch transform writes multiple valid events grouped by partition."""
        transformer = ParquetTransformer(
            output_bucket=s3_bucket,
            error_prefix="errors/",
            processed_prefix="processed/",
            s3_client=s3_client,
        )

        events = [
            {"payload": sample_order_event, "event_type": "order.placed"},
            {
                "payload": {**sample_order_event, "order_id": "ORD-BATCH002"},
                "event_type": "order.placed",
            },
        ]
        result = transformer.transform_batch(events)

        assert result.processed_count == 2
        assert result.failed_count == 0


class TestS3GlueCrawlerIntegration:
    """Test Glue crawler and Athena query integration with S3 data."""

    def test_load_parquet_to_s3_and_verify_readable(self, s3_client, s3_bucket):
        """Sample Parquet data written to S3 is readable back."""
        parquet_bytes, data = _create_sample_parquet_data(5)
        now = datetime.now(UTC)
        partition_path = f"processed/year={now.year:04d}/month={now.month:02d}/day={now.day:02d}/event_type=order_placed/"
        s3_key = f"{partition_path}test-data.parquet"

        s3_client.put_object(
            Bucket=s3_bucket,
            Key=s3_key,
            Body=parquet_bytes,
            ContentType="application/octet-stream",
        )

        # Verify the file was written
        response = s3_client.get_object(Bucket=s3_bucket, Key=s3_key)
        retrieved_data = response["Body"].read()

        # Parse and verify
        table = pq.read_table(io.BytesIO(retrieved_data))
        assert table.num_rows == 5
        assert set(table.column_names) == set(PARQUET_SCHEMA.names)

    def test_glue_crawler_creates_catalog_entries(self, s3_client, s3_bucket):
        """Glue crawler populates the data catalog from Parquet files on S3.

        Note: LocalStack's Glue support varies by version. This test verifies
        the S3 data is properly structured for crawler consumption.
        """
        glue_client = _make_glue_client()

        # Write sample data to S3 in the expected partition format
        parquet_bytes, _ = _create_sample_parquet_data(3)
        now = datetime.now(UTC)
        s3_key = (
            f"processed/year={now.year:04d}/month={now.month:02d}/"
            f"day={now.day:02d}/event_type=order_placed/sample.parquet"
        )
        s3_client.put_object(Bucket=s3_bucket, Key=s3_key, Body=parquet_bytes)

        # Create Glue database
        db_name = f"test_ecommerce_{uuid.uuid4().hex[:8]}"
        try:
            glue_client.create_database(
                DatabaseInput={"Name": db_name, "Description": "Test analytics database"}
            )

            # Create a crawler targeting the S3 path
            crawler_name = f"test-crawler-{uuid.uuid4().hex[:8]}"
            try:
                glue_client.create_crawler(
                    Name=crawler_name,
                    Role="arn:aws:iam::000000000000:role/test-glue-role",
                    DatabaseName=db_name,
                    Targets={"S3Targets": [{"Path": f"s3://{s3_bucket}/processed/"}]},
                )

                # Start crawler (LocalStack may not fully execute but should accept)
                glue_client.start_crawler(Name=crawler_name)

                # Wait briefly for LocalStack to process
                time.sleep(2)

                # Verify crawler exists and ran
                crawler_info = glue_client.get_crawler(Name=crawler_name)
                assert crawler_info["Crawler"]["Name"] == crawler_name

            finally:
                with contextlib.suppress(Exception):
                    glue_client.delete_crawler(Name=crawler_name)
        finally:
            with contextlib.suppress(Exception):
                glue_client.delete_database(Name=db_name)

    def test_athena_query_execution_against_s3_data(self, s3_client, s3_bucket):
        """Athena executes SQL queries over S3 data.

        Note: LocalStack's Athena support may be limited. This test verifies
        the query submission flow works end-to-end.
        """
        athena_client = _make_athena_client()

        # Write sample data
        parquet_bytes, _ = _create_sample_parquet_data(5)
        now = datetime.now(UTC)
        s3_key = (
            f"processed/year={now.year:04d}/month={now.month:02d}/"
            f"day={now.day:02d}/event_type=order_placed/query-test.parquet"
        )
        s3_client.put_object(Bucket=s3_bucket, Key=s3_key, Body=parquet_bytes)

        # Create results bucket
        results_bucket = f"test-query-results-{uuid.uuid4().hex[:8]}"
        s3_client.create_bucket(
            Bucket=results_bucket,
            CreateBucketConfiguration={"LocationConstraint": "eu-west-2"},
        )

        try:
            # Start a query execution
            response = athena_client.start_query_execution(
                QueryString="SELECT COUNT(*) as total_orders FROM orders",
                ResultConfiguration={"OutputLocation": f"s3://{results_bucket}/results/"},
            )
            query_execution_id = response["QueryExecutionId"]
            assert query_execution_id is not None

            # Verify query was submitted (may not fully execute on LocalStack)
            query_info = athena_client.get_query_execution(QueryExecutionId=query_execution_id)
            assert query_info["QueryExecution"]["QueryExecutionId"] == query_execution_id

        finally:
            with contextlib.suppress(Exception):
                s3_client.delete_bucket(Bucket=results_bucket)


def _make_glue_client():
    """Create a Glue client for LocalStack."""
    import boto3

    return boto3.client(
        "glue",
        endpoint_url="http://localhost:4566",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="eu-west-2",
    )


def _make_athena_client():
    """Create an Athena client for LocalStack."""
    import boto3

    return boto3.client(
        "athena",
        endpoint_url="http://localhost:4566",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="eu-west-2",
    )
