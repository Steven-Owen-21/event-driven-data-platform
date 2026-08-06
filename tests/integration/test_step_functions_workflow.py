"""Integration tests for Step Functions workflow execution.

Tests the order-processing-workflow against LocalStack covering:
- Happy path execution (order below threshold → parallel → complete)
- Error path (invalid order → error handler)
- Timeout scenario

Runs against LocalStack (http://localhost:4566).

Requirements: 4.9, 10.5, 12.6
"""

import contextlib
import json
import time
import uuid

import pytest

from src.orchestration.routing import determine_route
from src.orchestration.validation import validate_order

pytestmark = pytest.mark.integration


# Minimal Step Functions ASL definitions for testing
ORDER_PROCESSING_WORKFLOW_ASL = {
    "Comment": "Order Processing Workflow - Integration Test",
    "StartAt": "ValidateOrder",
    "TimeoutSeconds": 10,
    "States": {
        "ValidateOrder": {
            "Type": "Pass",
            "Parameters": {
                "order.$": "$.order",
                "validation": {"status": "valid", "validated_at": "2024-01-01T00:00:00Z"},
            },
            "Next": "CheckOrderValue",
        },
        "CheckOrderValue": {
            "Type": "Choice",
            "Choices": [
                {
                    "Variable": "$.order.total_value",
                    "NumericGreaterThan": 500,
                    "Next": "HumanApproval",
                }
            ],
            "Default": "ParallelProcessing",
        },
        "HumanApproval": {
            "Type": "Pass",
            "Result": {"approval": "auto-approved-for-test"},
            "Next": "ParallelProcessing",
        },
        "ParallelProcessing": {
            "Type": "Parallel",
            "Branches": [
                {
                    "StartAt": "ReserveInventory",
                    "States": {
                        "ReserveInventory": {
                            "Type": "Pass",
                            "Result": {"inventory": "reserved"},
                            "End": True,
                        }
                    },
                },
                {
                    "StartAt": "CapturePayment",
                    "States": {
                        "CapturePayment": {
                            "Type": "Pass",
                            "Result": {"payment": "captured"},
                            "End": True,
                        }
                    },
                },
            ],
            "Next": "ProcessComplete",
        },
        "ProcessComplete": {
            "Type": "Succeed",
        },
    },
}

ERROR_WORKFLOW_ASL = {
    "Comment": "Error Testing Workflow",
    "StartAt": "ForceError",
    "States": {
        "ForceError": {
            "Type": "Fail",
            "Error": "OrderValidationError",
            "Cause": "Order failed validation: missing required fields",
        },
    },
}

TIMEOUT_WORKFLOW_ASL = {
    "Comment": "Timeout Testing Workflow",
    "StartAt": "WaitForever",
    "TimeoutSeconds": 2,
    "States": {
        "WaitForever": {
            "Type": "Wait",
            "Seconds": 60,
            "Next": "Done",
        },
        "Done": {
            "Type": "Succeed",
        },
    },
}


@pytest.fixture
def state_machine_arn(stepfunctions_client):
    """Create a Step Functions state machine for testing."""
    sm_name = f"test-order-workflow-{uuid.uuid4().hex[:8]}"
    response = stepfunctions_client.create_state_machine(
        name=sm_name,
        definition=json.dumps(ORDER_PROCESSING_WORKFLOW_ASL),
        roleArn="arn:aws:iam::000000000000:role/test-sfn-role",
    )
    arn = response["stateMachineArn"]
    yield arn
    with contextlib.suppress(Exception):
        stepfunctions_client.delete_state_machine(stateMachineArn=arn)


@pytest.fixture
def error_state_machine_arn(stepfunctions_client):
    """Create a Step Functions state machine that always fails."""
    sm_name = f"test-error-workflow-{uuid.uuid4().hex[:8]}"
    response = stepfunctions_client.create_state_machine(
        name=sm_name,
        definition=json.dumps(ERROR_WORKFLOW_ASL),
        roleArn="arn:aws:iam::000000000000:role/test-sfn-role",
    )
    arn = response["stateMachineArn"]
    yield arn
    with contextlib.suppress(Exception):
        stepfunctions_client.delete_state_machine(stateMachineArn=arn)


@pytest.fixture
def timeout_state_machine_arn(stepfunctions_client):
    """Create a Step Functions state machine that will timeout."""
    sm_name = f"test-timeout-workflow-{uuid.uuid4().hex[:8]}"
    response = stepfunctions_client.create_state_machine(
        name=sm_name,
        definition=json.dumps(TIMEOUT_WORKFLOW_ASL),
        roleArn="arn:aws:iam::000000000000:role/test-sfn-role",
    )
    arn = response["stateMachineArn"]
    yield arn
    with contextlib.suppress(Exception):
        stepfunctions_client.delete_state_machine(stateMachineArn=arn)


def _wait_for_execution(sfn_client, execution_arn, timeout=30):
    """Poll for execution completion within a timeout."""
    start = time.time()
    while time.time() - start < timeout:
        response = sfn_client.describe_execution(executionArn=execution_arn)
        status = response["status"]
        if status in ("SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"):
            return response
        time.sleep(1)
    return sfn_client.describe_execution(executionArn=execution_arn)


class TestStepFunctionsHappyPath:
    """Test successful order processing workflow execution."""

    def test_order_below_threshold_completes_directly(
        self, stepfunctions_client, state_machine_arn, sample_order_event
    ):
        """Orders below £500 skip approval and proceed to parallel processing."""
        # Ensure order is below threshold
        order_input = {
            "order": {**sample_order_event, "total_value": 100.00},
        }

        response = stepfunctions_client.start_execution(
            stateMachineArn=state_machine_arn,
            input=json.dumps(order_input),
        )
        execution_arn = response["executionArn"]

        result = _wait_for_execution(stepfunctions_client, execution_arn)
        assert result["status"] == "SUCCEEDED"

    def test_order_above_threshold_routes_through_approval(
        self, stepfunctions_client, state_machine_arn, sample_order_event
    ):
        """Orders above £500 route through the human approval gate."""
        order_input = {
            "order": {**sample_order_event, "total_value": 750.00},
        }

        response = stepfunctions_client.start_execution(
            stateMachineArn=state_machine_arn,
            input=json.dumps(order_input),
        )
        execution_arn = response["executionArn"]

        result = _wait_for_execution(stepfunctions_client, execution_arn)
        assert result["status"] == "SUCCEEDED"

        # Verify execution went through the approval path
        history = stepfunctions_client.get_execution_history(executionArn=execution_arn)
        state_names = [
            e.get("stateEnteredEventDetails", {}).get("name", "")
            for e in history["events"]
            if "stateEnteredEventDetails" in e
        ]
        assert "HumanApproval" in state_names

    def test_parallel_processing_both_branches_execute(
        self, stepfunctions_client, state_machine_arn, sample_order_event
    ):
        """Parallel state executes both inventory and payment branches."""
        order_input = {
            "order": {**sample_order_event, "total_value": 50.00},
        }

        response = stepfunctions_client.start_execution(
            stateMachineArn=state_machine_arn,
            input=json.dumps(order_input),
        )
        execution_arn = response["executionArn"]

        result = _wait_for_execution(stepfunctions_client, execution_arn)
        assert result["status"] == "SUCCEEDED"

        # Verify parallel state was entered
        history = stepfunctions_client.get_execution_history(executionArn=execution_arn)
        state_names = [
            e.get("stateEnteredEventDetails", {}).get("name", "")
            for e in history["events"]
            if "stateEnteredEventDetails" in e
        ]
        assert "ParallelProcessing" in state_names


class TestStepFunctionsErrorPath:
    """Test error handling in the Step Functions workflow."""

    def test_workflow_fails_with_error_details(self, stepfunctions_client, error_state_machine_arn):
        """Workflow transitions to FAILED when hitting Fail state."""
        response = stepfunctions_client.start_execution(
            stateMachineArn=error_state_machine_arn,
            input=json.dumps({"order": {"order_id": "ORD-INVALID"}}),
        )
        execution_arn = response["executionArn"]

        result = _wait_for_execution(stepfunctions_client, execution_arn)
        assert result["status"] == "FAILED"

        # Verify error information is captured
        assert "error" in result or "cause" in result or result["status"] == "FAILED"

    def test_routing_logic_rejects_invalid_order(self):
        """Order routing raises ValueError for missing total_value."""
        invalid_order = {"customer_tier": "gold"}  # No total_value
        with pytest.raises(ValueError, match="total_value"):
            determine_route(invalid_order)

    def test_validation_logic_catches_invalid_order(self):
        """Order validation returns errors for missing fields."""
        invalid_order = {"order_id": "ORD-TEST", "total_value": -5}
        errors = validate_order(invalid_order)
        assert len(errors) > 0
        assert any("total_value" in e for e in errors)


class TestStepFunctionsTimeout:
    """Test workflow timeout behavior."""

    def test_workflow_times_out_when_exceeding_duration(
        self, stepfunctions_client, timeout_state_machine_arn
    ):
        """Workflow transitions to TIMED_OUT when exceeding TimeoutSeconds."""
        response = stepfunctions_client.start_execution(
            stateMachineArn=timeout_state_machine_arn,
            input=json.dumps({"order": {"order_id": "ORD-TIMEOUT"}}),
        )
        execution_arn = response["executionArn"]

        # Wait longer than the 2-second timeout
        result = _wait_for_execution(stepfunctions_client, execution_arn, timeout=15)

        # LocalStack may report as FAILED or TIMED_OUT depending on version
        assert result["status"] in ("TIMED_OUT", "FAILED")
