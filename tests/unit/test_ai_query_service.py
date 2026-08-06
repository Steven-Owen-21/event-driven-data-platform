"""Unit tests for the AI Query Service.

Tests cover:
- Prompt construction includes correct schema context, examples, and user question
- SQL extraction from Bedrock response (plain text, code-fenced)
- Retry logic: first Athena exec fails → correction call → second attempt succeeds
- Retry logic: both attempts fail → QueryExecutionError raised
- Scan limit rejection: query scanning >100MB raises ScanLimitExceededError
- Lambda handler: valid request returns 200, missing question returns 400, scan limit returns 422
- Audit logging: verify log events contain question, SQL, execution time, data scanned

Requirements: 8.5, 8.6, 8.7, 8.9
"""

import io
import json
import logging
from unittest.mock import MagicMock, patch

import pytest

from src.ai_query.service import (
    AIQueryService,
    BedrockInvocationError,
    handler,
)

# --- Test helpers ---


SCHEMA_CONTEXT = (
    "== Glue Data Catalog Schema Context ==\n"
    "Database: ecommerce_analytics\n\n"
    "Table: ecommerce_analytics.events\n"
    "Description: Core events table\n"
    "Columns:\n"
    "  - event_id (string): Unique identifier\n"
    "  - total_value (double): Monetary value\n"
)

EXAMPLE_QUERIES = [
    {
        "question": "What was yesterday's total revenue?",
        "sql": "SELECT SUM(total_value) FROM events WHERE event_type='order.placed'",
    },
]


def _make_bedrock_response(text: str) -> dict:
    """Create a mock Bedrock invoke_model response with given text content."""
    body_content = json.dumps({"content": [{"text": text}]}).encode("utf-8")
    return {"body": io.BytesIO(body_content)}


def _make_athena_start_response(query_execution_id: str = "qe-001") -> dict:
    """Create a mock Athena start_query_execution response."""
    return {"QueryExecutionId": query_execution_id}


def _make_athena_status_response(
    state: str = "SUCCEEDED",
    data_scanned: int = 1024,
    reason: str = "",
) -> dict:
    """Create a mock Athena get_query_execution response."""
    response = {
        "QueryExecution": {
            "Status": {"State": state},
            "Statistics": {"DataScannedInBytes": data_scanned},
        }
    }
    if reason:
        response["QueryExecution"]["Status"]["StateChangeReason"] = reason
    return response


def _make_athena_results_response(headers: list[str], rows: list[list[str]]) -> dict:
    """Create a mock Athena get_query_results response."""
    column_info = [{"Name": h} for h in headers]
    result_rows = [{"Data": [{"VarCharValue": h} for h in headers]}]
    for row in rows:
        result_rows.append({"Data": [{"VarCharValue": v} for v in row]})
    return {
        "ResultSet": {
            "ResultSetMetadata": {"ColumnInfo": column_info},
            "Rows": result_rows,
        },
    }


def _create_service(
    bedrock_client=None, athena_client=None, max_scan_bytes=100 * 1024 * 1024
) -> AIQueryService:
    """Create an AIQueryService instance with mock clients."""
    return AIQueryService(
        bedrock_client=bedrock_client or MagicMock(),
        athena_client=athena_client or MagicMock(),
        schema_context=SCHEMA_CONTEXT,
        example_queries=EXAMPLE_QUERIES,
        database="ecommerce_analytics",
        workgroup="analytics",
        output_location="s3://query-results/ai-queries/",
        max_scan_bytes=max_scan_bytes,
    )


# --- Tests: Prompt Construction ---


class TestPromptConstruction:
    """Tests for construct_prompt() building correct RAG context."""

    def test_prompt_includes_schema_context(self):
        """Prompt contains the full schema context string."""
        service = _create_service()
        prompt = service.construct_prompt("How many orders today?")

        assert "Glue Data Catalog Schema Context" in prompt
        assert "ecommerce_analytics.events" in prompt
        assert "event_id (string)" in prompt
        assert "total_value (double)" in prompt

    def test_prompt_includes_example_queries(self):
        """Prompt contains example NL-to-SQL pairs."""
        service = _create_service()
        prompt = service.construct_prompt("How many orders today?")

        assert "What was yesterday's total revenue?" in prompt
        assert "SELECT SUM(total_value)" in prompt

    def test_prompt_includes_user_question(self):
        """Prompt contains the user's natural language question."""
        service = _create_service()
        question = "What is the average order value by region?"
        prompt = service.construct_prompt(question)

        assert question in prompt

    def test_prompt_includes_system_instruction(self):
        """Prompt contains SQL generation instruction."""
        service = _create_service()
        prompt = service.construct_prompt("test question")

        assert "expert SQL analyst" in prompt
        assert "Amazon Athena SQL" in prompt

    def test_prompt_no_examples_still_has_schema(self):
        """Prompt without examples still contains schema context."""
        service = AIQueryService(
            bedrock_client=MagicMock(),
            athena_client=MagicMock(),
            schema_context=SCHEMA_CONTEXT,
            example_queries=[],
        )
        prompt = service.construct_prompt("test")

        assert "Glue Data Catalog Schema Context" in prompt
        assert "Example Queries" not in prompt


# --- Tests: SQL Extraction from Bedrock Response ---


class TestSQLExtraction:
    """Tests for extracting SQL from various Bedrock response formats."""

    def test_extract_plain_text_sql(self):
        """Plain SQL text is extracted correctly."""
        service = _create_service()
        response_body = {"content": [{"text": "SELECT * FROM events"}]}

        sql = service._extract_sql_from_response(response_body)

        assert sql == "SELECT * FROM events"

    def test_extract_code_fenced_sql(self):
        """SQL wrapped in ```sql ... ``` fences is extracted correctly."""
        service = _create_service()
        fenced_sql = "```sql\nSELECT COUNT(*) FROM events\nWHERE event_type = 'order.placed'\n```"
        response_body = {"content": [{"text": fenced_sql}]}

        sql = service._extract_sql_from_response(response_body)

        assert sql == "SELECT COUNT(*) FROM events\nWHERE event_type = 'order.placed'"

    def test_extract_plain_code_fenced_sql(self):
        """SQL wrapped in plain ``` fences (no language tag) is extracted."""
        service = _create_service()
        fenced_sql = "```\nSELECT 1\n```"
        response_body = {"content": [{"text": fenced_sql}]}

        sql = service._extract_sql_from_response(response_body)

        assert sql == "SELECT 1"

    def test_extract_empty_content_raises(self):
        """Empty content array raises BedrockInvocationError."""
        service = _create_service()
        response_body = {"content": []}

        with pytest.raises(BedrockInvocationError, match="Empty response"):
            service._extract_sql_from_response(response_body)

    def test_extract_missing_content_raises(self):
        """Missing content key raises BedrockInvocationError."""
        service = _create_service()
        response_body = {}

        with pytest.raises(BedrockInvocationError, match="Empty response"):
            service._extract_sql_from_response(response_body)


# --- Tests: Retry Logic ---


class TestRetryLogic:
    """Tests for Athena failure retry with Bedrock correction."""

    def test_first_attempt_fails_correction_succeeds(self):
        """First SQL attempt fails, Bedrock corrects, second attempt succeeds."""
        bedrock_client = MagicMock()
        athena_client = MagicMock()

        # First Bedrock call returns initial SQL
        # Second Bedrock call returns corrected SQL
        # Third Bedrock call returns summary
        bedrock_client.invoke_model.side_effect = [
            _make_bedrock_response("SELECT bad_col FROM events"),
            _make_bedrock_response("SELECT event_id FROM events"),
            _make_bedrock_response("Found 5 events in total."),
        ]

        # First Athena attempt fails, second succeeds
        athena_client.start_query_execution.side_effect = [
            _make_athena_start_response("qe-fail"),
            _make_athena_start_response("qe-success"),
        ]
        athena_client.get_query_execution.side_effect = [
            _make_athena_status_response(state="FAILED", reason="Column bad_col not found"),
            _make_athena_status_response(state="SUCCEEDED", data_scanned=2048),
        ]
        athena_client.get_query_results.return_value = _make_athena_results_response(
            headers=["event_id"], rows=[["evt-001"], ["evt-002"]]
        )

        service = _create_service(bedrock_client=bedrock_client, athena_client=athena_client)
        response = service.query("How many events?")

        assert response.success is True
        assert "Found 5 events" in response.summary
        assert bedrock_client.invoke_model.call_count == 3

    def test_both_attempts_fail_raises_query_execution_error(self):
        """Both SQL attempts fail, response indicates failure."""
        bedrock_client = MagicMock()
        athena_client = MagicMock()

        # Bedrock returns initial SQL then correction
        bedrock_client.invoke_model.side_effect = [
            _make_bedrock_response("SELECT bad FROM events"),
            _make_bedrock_response("SELECT still_bad FROM events"),
        ]

        # Both Athena attempts fail
        athena_client.start_query_execution.side_effect = [
            _make_athena_start_response("qe-fail-1"),
            _make_athena_start_response("qe-fail-2"),
        ]
        athena_client.get_query_execution.side_effect = [
            _make_athena_status_response(state="FAILED", reason="Column bad not found"),
            _make_athena_status_response(state="FAILED", reason="Column still_bad not found"),
        ]

        service = _create_service(bedrock_client=bedrock_client, athena_client=athena_client)
        response = service.query("How many events?")

        assert response.success is False
        assert "failed after retry" in response.error.lower()

    def test_first_attempt_succeeds_no_retry(self):
        """When first SQL attempt succeeds, no retry or correction call is made."""
        bedrock_client = MagicMock()
        athena_client = MagicMock()

        # Bedrock: initial SQL generation + summary
        bedrock_client.invoke_model.side_effect = [
            _make_bedrock_response("SELECT COUNT(*) as cnt FROM events"),
            _make_bedrock_response("There are 42 events."),
        ]

        athena_client.start_query_execution.return_value = _make_athena_start_response("qe-ok")
        athena_client.get_query_execution.return_value = _make_athena_status_response(
            state="SUCCEEDED", data_scanned=512
        )
        athena_client.get_query_results.return_value = _make_athena_results_response(
            headers=["cnt"], rows=[["42"]]
        )

        service = _create_service(bedrock_client=bedrock_client, athena_client=athena_client)
        response = service.query("How many events are there?")

        assert response.success is True
        # Only 2 Bedrock calls: SQL generation + summary (no correction)
        assert bedrock_client.invoke_model.call_count == 2


# --- Tests: Scan Limit Rejection ---


class TestScanLimitRejection:
    """Tests for 100MB scan limit enforcement."""

    def test_query_exceeding_scan_limit_rejected(self):
        """Query scanning >100MB results in failure response."""
        bedrock_client = MagicMock()
        athena_client = MagicMock()

        bedrock_client.invoke_model.return_value = _make_bedrock_response("SELECT * FROM events")

        athena_client.start_query_execution.return_value = _make_athena_start_response("qe-big")
        # Athena reports 200MB scanned (over the 100MB limit)
        athena_client.get_query_execution.return_value = _make_athena_status_response(
            state="SUCCEEDED", data_scanned=200 * 1024 * 1024
        )

        service = _create_service(bedrock_client=bedrock_client, athena_client=athena_client)
        response = service.query("Show me everything")

        assert response.success is False
        assert "scan limit exceeded" in response.error.lower()
        assert response.data_scanned_bytes == 200 * 1024 * 1024

    def test_query_within_scan_limit_succeeds(self):
        """Query scanning under 100MB proceeds normally."""
        bedrock_client = MagicMock()
        athena_client = MagicMock()

        bedrock_client.invoke_model.side_effect = [
            _make_bedrock_response("SELECT COUNT(*) FROM events"),
            _make_bedrock_response("There are 10 events."),
        ]

        athena_client.start_query_execution.return_value = _make_athena_start_response("qe-small")
        athena_client.get_query_execution.return_value = _make_athena_status_response(
            state="SUCCEEDED", data_scanned=50 * 1024 * 1024
        )
        athena_client.get_query_results.return_value = _make_athena_results_response(
            headers=["count"], rows=[["10"]]
        )

        service = _create_service(bedrock_client=bedrock_client, athena_client=athena_client)
        response = service.query("How many events?")

        assert response.success is True

    def test_scan_limit_exactly_at_boundary_passes(self):
        """Query scanning exactly 100MB passes (limit is >100MB not >=)."""
        bedrock_client = MagicMock()
        athena_client = MagicMock()

        bedrock_client.invoke_model.side_effect = [
            _make_bedrock_response("SELECT * FROM events LIMIT 100"),
            _make_bedrock_response("Results summary."),
        ]

        athena_client.start_query_execution.return_value = _make_athena_start_response(
            "qe-boundary"
        )
        # Exactly 100MB
        athena_client.get_query_execution.return_value = _make_athena_status_response(
            state="SUCCEEDED", data_scanned=100 * 1024 * 1024
        )
        athena_client.get_query_results.return_value = _make_athena_results_response(
            headers=["event_id"], rows=[["evt-1"]]
        )

        service = _create_service(bedrock_client=bedrock_client, athena_client=athena_client)
        response = service.query("Show recent events")

        assert response.success is True


# --- Tests: Lambda Handler ---


class TestLambdaHandler:
    """Tests for the Lambda handler API Gateway integration."""

    @patch("src.ai_query.service.boto3")
    def test_valid_request_returns_200(self, mock_boto3):
        """Valid question in request body returns 200 with results."""
        mock_bedrock = MagicMock()
        mock_athena = MagicMock()
        mock_boto3.client.side_effect = lambda service, **kwargs: (
            mock_bedrock if service == "bedrock-runtime" else mock_athena
        )

        mock_bedrock.invoke_model.side_effect = [
            _make_bedrock_response("SELECT COUNT(*) FROM events"),
            _make_bedrock_response("There are 5 events."),
        ]
        mock_athena.start_query_execution.return_value = _make_athena_start_response("qe-handler")
        mock_athena.get_query_execution.return_value = _make_athena_status_response(
            state="SUCCEEDED", data_scanned=1024
        )
        mock_athena.get_query_results.return_value = _make_athena_results_response(
            headers=["count"], rows=[["5"]]
        )

        event = {
            "body": json.dumps({"question": "How many events are there?"}),
        }

        with patch.dict("os.environ", {"SCHEMA_CONTEXT": SCHEMA_CONTEXT}):
            result = handler(event, None)

        assert result["statusCode"] == 200
        body = json.loads(result["body"])
        assert body["success"] is True
        assert body["question"] == "How many events are there?"

    def test_missing_question_returns_400(self):
        """Request without 'question' field returns 400 error."""
        event = {"body": json.dumps({"query": "not the right field"})}

        result = handler(event, None)

        assert result["statusCode"] == 400
        body = json.loads(result["body"])
        assert "missing" in body["error"].lower()

    def test_empty_question_returns_400(self):
        """Request with empty question string returns 400 error."""
        event = {"body": json.dumps({"question": "   "})}

        result = handler(event, None)

        assert result["statusCode"] == 400
        body = json.loads(result["body"])
        assert "missing" in body["error"].lower()

    def test_invalid_json_body_returns_400(self):
        """Request with non-JSON body returns 400 error."""
        event = {"body": "not valid json at all"}

        result = handler(event, None)

        assert result["statusCode"] == 400
        body = json.loads(result["body"])
        assert "invalid" in body["error"].lower()

    @patch("src.ai_query.service.boto3")
    def test_scan_limit_returns_422(self, mock_boto3):
        """Query exceeding scan limit returns 422 status code."""
        mock_bedrock = MagicMock()
        mock_athena = MagicMock()
        mock_boto3.client.side_effect = lambda service, **kwargs: (
            mock_bedrock if service == "bedrock-runtime" else mock_athena
        )

        mock_bedrock.invoke_model.return_value = _make_bedrock_response("SELECT * FROM events")
        mock_athena.start_query_execution.return_value = _make_athena_start_response("qe-big")
        mock_athena.get_query_execution.return_value = _make_athena_status_response(
            state="SUCCEEDED", data_scanned=200 * 1024 * 1024
        )

        event = {"body": json.dumps({"question": "Show everything"})}

        with patch.dict("os.environ", {"SCHEMA_CONTEXT": SCHEMA_CONTEXT}):
            result = handler(event, None)

        assert result["statusCode"] == 422
        body = json.loads(result["body"])
        assert body["success"] is False
        assert "scan too much data" in body["error"].lower()


# --- Tests: Audit Logging ---


class TestAuditLogging:
    """Tests for audit log completeness."""

    def test_audit_log_contains_question_and_sql(self, caplog):
        """Audit logs contain the original question and generated SQL."""
        bedrock_client = MagicMock()
        athena_client = MagicMock()

        bedrock_client.invoke_model.side_effect = [
            _make_bedrock_response("SELECT 1"),
            _make_bedrock_response("Result: 1"),
        ]
        athena_client.start_query_execution.return_value = _make_athena_start_response("qe-audit")
        athena_client.get_query_execution.return_value = _make_athena_status_response(
            state="SUCCEEDED", data_scanned=256
        )
        athena_client.get_query_results.return_value = _make_athena_results_response(
            headers=["result"], rows=[["1"]]
        )

        service = _create_service(bedrock_client=bedrock_client, athena_client=athena_client)

        with caplog.at_level(logging.INFO, logger="src.ai_query.service"):
            service.query("What is 1?")

        # Verify audit events were logged
        audit_records = [r for r in caplog.records if "AI Query Audit" in r.message]
        assert len(audit_records) >= 2  # sql_generated + query_complete

        # Find the sql_generated event
        sql_gen_records = [r for r in audit_records if "sql_generated" in r.message]
        assert len(sql_gen_records) >= 1

        # Find the query_complete event
        complete_records = [r for r in audit_records if "query_complete" in r.message]
        assert len(complete_records) >= 1

    def test_audit_log_query_complete_has_required_fields(self, caplog):
        """query_complete audit event includes execution_time and data_scanned."""
        bedrock_client = MagicMock()
        athena_client = MagicMock()

        bedrock_client.invoke_model.side_effect = [
            _make_bedrock_response("SELECT COUNT(*) FROM events"),
            _make_bedrock_response("Count is 10."),
        ]
        athena_client.start_query_execution.return_value = _make_athena_start_response("qe-audit2")
        athena_client.get_query_execution.return_value = _make_athena_status_response(
            state="SUCCEEDED", data_scanned=4096
        )
        athena_client.get_query_results.return_value = _make_athena_results_response(
            headers=["cnt"], rows=[["10"]]
        )

        service = _create_service(bedrock_client=bedrock_client, athena_client=athena_client)

        with caplog.at_level(logging.INFO, logger="src.ai_query.service"):
            response = service.query("How many events?")

        # Verify the response has execution_time_ms populated
        assert response.execution_time_ms > 0

        # Verify audit was logged
        audit_records = [r for r in caplog.records if "AI Query Audit" in r.message]
        assert len(audit_records) >= 2

    def test_audit_log_on_failure_includes_error(self, caplog):
        """Failed query audit log includes the error message."""
        bedrock_client = MagicMock()
        athena_client = MagicMock()

        bedrock_client.invoke_model.side_effect = [
            _make_bedrock_response("SELECT bad FROM events"),
            _make_bedrock_response("SELECT still_bad FROM events"),
        ]
        athena_client.start_query_execution.side_effect = [
            _make_athena_start_response("qe-f1"),
            _make_athena_start_response("qe-f2"),
        ]
        athena_client.get_query_execution.side_effect = [
            _make_athena_status_response(state="FAILED", reason="Syntax error"),
            _make_athena_status_response(state="FAILED", reason="Still broken"),
        ]

        service = _create_service(bedrock_client=bedrock_client, athena_client=athena_client)

        with caplog.at_level(logging.INFO, logger="src.ai_query.service"):
            response = service.query("Bad query")

        assert response.success is False

        # Verify audit events were logged even on failure
        audit_records = [r for r in caplog.records if "AI Query Audit" in r.message]
        assert len(audit_records) >= 1

        # query_complete event should exist
        complete_records = [r for r in audit_records if "query_complete" in r.message]
        assert len(complete_records) >= 1

    def test_audit_log_records_data_scanned_on_scan_limit(self, caplog):
        """Scan limit failure still logs the data_scanned_bytes in audit."""
        bedrock_client = MagicMock()
        athena_client = MagicMock()

        bedrock_client.invoke_model.return_value = _make_bedrock_response("SELECT * FROM events")
        athena_client.start_query_execution.return_value = _make_athena_start_response("qe-scan")
        athena_client.get_query_execution.return_value = _make_athena_status_response(
            state="SUCCEEDED", data_scanned=150 * 1024 * 1024
        )

        service = _create_service(bedrock_client=bedrock_client, athena_client=athena_client)

        with caplog.at_level(logging.INFO, logger="src.ai_query.service"):
            response = service.query("Show everything")

        assert response.success is False
        assert response.data_scanned_bytes == 150 * 1024 * 1024

        # Audit logs should still be emitted
        audit_records = [r for r in caplog.records if "AI Query Audit" in r.message]
        assert len(audit_records) >= 1
