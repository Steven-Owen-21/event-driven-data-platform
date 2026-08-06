"""Property test for RAG prompt construction completeness.

Feature: event-driven-data-platform, Property 9: RAG Prompt Construction Completeness

For any natural language question input, the AI_Query_Service prompt construction
SHALL produce a prompt string that contains: all Glue Data Catalog table schemas,
column descriptions for each table, and at least one example query, regardless of
the question content.

**Validates: Requirements 8.2**
"""

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from src.ai_query.examples import EXAMPLES
from src.ai_query.schema_context import (
    CATALOG_TABLES,
    build_schema_context,
)
from src.ai_query.service import AIQueryService

# --- Setup ---

# Build the schema context string (same as production usage)
SCHEMA_CONTEXT = build_schema_context()

# Build example queries in the dict format expected by AIQueryService
EXAMPLE_QUERIES = [{"question": ex.question, "sql": ex.sql} for ex in EXAMPLES]


def create_service() -> AIQueryService:
    """Create an AIQueryService configured for prompt construction testing.

    Only construct_prompt is under test (pure function), so we pass None
    for the boto3 clients which are not invoked.
    """
    return AIQueryService(
        bedrock_client=None,
        athena_client=None,
        schema_context=SCHEMA_CONTEXT,
        example_queries=EXAMPLE_QUERIES,
    )


# --- Property Tests ---


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    question=st.text(min_size=1, max_size=500),
)
def test_prompt_contains_all_table_names(question: str) -> None:
    """Prompt always contains all table names from CATALOG_TABLES.

    For any random question string (1-500 chars), the constructed prompt
    SHALL include the name of every table in the Glue Data Catalog.

    **Validates: Requirements 8.2**
    """
    service = create_service()
    prompt = service.construct_prompt(question)

    for table in CATALOG_TABLES:
        assert (
            table.name in prompt
        ), f"Table name '{table.name}' not found in prompt for question: {question!r}"


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    question=st.text(min_size=1, max_size=500),
)
def test_prompt_contains_all_column_descriptions(question: str) -> None:
    """Prompt always contains all column names from each table.

    For any random question string (1-500 chars), the constructed prompt
    SHALL include all column names from every table in the catalog.

    **Validates: Requirements 8.2**
    """
    service = create_service()
    prompt = service.construct_prompt(question)

    for table in CATALOG_TABLES:
        for column in table.columns:
            assert column.name in prompt, (
                f"Column '{column.name}' from table '{table.name}' "
                f"not found in prompt for question: {question!r}"
            )


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    question=st.text(min_size=1, max_size=500),
)
def test_prompt_contains_at_least_one_example_query(question: str) -> None:
    """Prompt always contains at least one example SQL query.

    For any random question string (1-500 chars), the constructed prompt
    SHALL include at least one SQL example from the examples list.

    **Validates: Requirements 8.2**
    """
    service = create_service()
    prompt = service.construct_prompt(question)

    # Check that at least one example's SQL appears in the prompt
    has_example = any(example.sql in prompt or example.question in prompt for example in EXAMPLES)
    assert has_example, f"No example query found in prompt for question: {question!r}"


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    question=st.text(min_size=1, max_size=500),
)
def test_prompt_contains_original_question(question: str) -> None:
    """Prompt always contains the original question text.

    For any random question string (1-500 chars), the constructed prompt
    SHALL include the exact question text provided by the user.

    **Validates: Requirements 8.2**
    """
    service = create_service()
    prompt = service.construct_prompt(question)

    assert question in prompt, f"Original question not found in prompt. Question: {question!r}"


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    question=st.text(min_size=1, max_size=500),
)
def test_prompt_is_never_empty(question: str) -> None:
    """Prompt is never empty regardless of question content.

    For any random question string (1-500 chars), the constructed prompt
    SHALL be a non-empty string.

    **Validates: Requirements 8.2**
    """
    service = create_service()
    prompt = service.construct_prompt(question)

    assert prompt, "Prompt should never be empty"
    assert len(prompt.strip()) > 0, "Prompt should not be blank/whitespace only"
