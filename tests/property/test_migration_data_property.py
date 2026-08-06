"""Property test for migration translation data preservation.

Feature: event-driven-data-platform, Property 10: Migration Translation Data Preservation

For any valid legacy REST request with mapped fields, the Migration_Adapter SHALL
produce a valid platform event where every mapped legacy field value appears in the
corresponding platform schema field, preserving all data through the translation
without loss.

**Validates: Requirements 9.1, 9.2, 9.6**
"""

import json
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from src.migration.adapter import MigrationAdapter

# --- Load field mapping configuration ---

_MAPPING_PATH = Path(__file__).parent.parent.parent / "src" / "migration" / "field_mapping.json"

with open(_MAPPING_PATH) as _f:
    _FIELD_MAPPING = json.load(_f)

_MAPPINGS = _FIELD_MAPPING.get("field_mappings", {})
_ITEM_MAPPINGS = _FIELD_MAPPING.get("item_mappings", {})


# --- Hypothesis Strategies ---

# Strategy for generating a single legacy line item
legacy_item_strategy = st.fixed_dictionaries(
    {
        "sku": st.text(min_size=1, max_size=30),
        "desc": st.text(min_size=1, max_size=100),
        "cat": st.text(min_size=1, max_size=50),
        "qty": st.integers(min_value=1, max_value=1000),
        "price": st.floats(
            min_value=0.01, max_value=99999.99, allow_nan=False, allow_infinity=False
        ),
    }
)

# Strategy for generating a complete legacy payload with all mapped fields
legacy_payload_strategy = st.fixed_dictionaries(
    {
        "orderNumber": st.text(min_size=1, max_size=30),
        "custRef": st.text(min_size=1, max_size=30),
        "custTier": st.sampled_from(["bronze", "silver", "gold", "platinum"]),
        "orderTotal": st.floats(
            min_value=0.01, max_value=999999.99, allow_nan=False, allow_infinity=False
        ),
        "curr": st.sampled_from(["GBP", "EUR", "USD"]),
        "ts": st.text(min_size=10, max_size=30),
        "region": st.text(min_size=1, max_size=30),
        "lineItems": st.lists(legacy_item_strategy, min_size=1, max_size=5),
    }
)


def create_adapter() -> MigrationAdapter:
    """Create a MigrationAdapter configured with the project field mapping.

    Only translate() is under test (pure function), so we pass None-like
    values for boto3 clients which are not invoked.
    """
    return MigrationAdapter(
        field_mapping=_FIELD_MAPPING,
        event_bus_name="test-bus",
        cloudwatch_client=None,
        eventbridge_client=None,
    )


# --- Property Tests ---


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(payload=legacy_payload_strategy)
def test_top_level_field_values_preserved(payload: dict) -> None:
    """Every mapped top-level legacy field value appears in the translated output.

    For any valid legacy payload, translating it SHALL produce an output where
    each mapped field's original value is preserved exactly in the corresponding
    platform schema field.

    **Validates: Requirements 9.1, 9.2**
    """
    adapter = create_adapter()
    result = adapter.translate(payload)

    # Check all non-lineItems top-level mapped fields
    for legacy_key, platform_key in _MAPPINGS.items():
        if legacy_key == "lineItems":
            continue  # Items tested separately
        if legacy_key in payload:
            assert result[platform_key] == payload[legacy_key], (
                f"Value mismatch for {legacy_key}→{platform_key}: "
                f"input={payload[legacy_key]!r}, output={result.get(platform_key)!r}"
            )


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(payload=legacy_payload_strategy)
def test_line_item_field_values_preserved(payload: dict) -> None:
    """Every mapped item-level legacy field value appears in the translated output items.

    For any valid legacy payload with lineItems, translating it SHALL produce
    output items where each item's mapped field values are preserved exactly.

    **Validates: Requirements 9.1, 9.2**
    """
    adapter = create_adapter()
    result = adapter.translate(payload)

    # lineItems maps to "items" in the platform schema
    items_platform_key = _MAPPINGS.get("lineItems", "items")
    translated_items = result[items_platform_key]

    assert len(translated_items) == len(payload["lineItems"]), (
        f"Item count mismatch: input={len(payload['lineItems'])}, "
        f"output={len(translated_items)}"
    )

    for i, (legacy_item, translated_item) in enumerate(
        zip(payload["lineItems"], translated_items, strict=False)
    ):
        for legacy_key, platform_key in _ITEM_MAPPINGS.items():
            if legacy_key in legacy_item:
                assert translated_item[platform_key] == legacy_item[legacy_key], (
                    f"Item[{i}] value mismatch for {legacy_key}→{platform_key}: "
                    f"input={legacy_item[legacy_key]!r}, "
                    f"output={translated_item.get(platform_key)!r}"
                )


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(payload=legacy_payload_strategy)
def test_all_mapped_fields_present_in_output(payload: dict) -> None:
    """All mapped fields from the legacy payload appear as keys in the translated output.

    For any valid legacy payload containing mapped fields, the translated output
    SHALL contain platform-schema keys for every mapped legacy field that was present.

    **Validates: Requirements 9.2, 9.6**
    """
    adapter = create_adapter()
    result = adapter.translate(payload)

    for legacy_key, platform_key in _MAPPINGS.items():
        if legacy_key in payload:
            assert platform_key in result, (
                f"Platform key '{platform_key}' missing from output. "
                f"Legacy key '{legacy_key}' was present in input."
            )


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(payload=legacy_payload_strategy)
def test_translation_does_not_lose_data(payload: dict) -> None:
    """No mapped field data is lost during translation.

    For any valid legacy payload, every value from a mapped field in the input
    SHALL appear somewhere in the output (either in the top-level translated
    fields or in the translated items), ensuring zero data loss.

    **Validates: Requirements 9.1, 9.6**
    """
    adapter = create_adapter()
    result = adapter.translate(payload)

    # Verify every top-level mapped value is reachable in the output
    for legacy_key, platform_key in _MAPPINGS.items():
        if legacy_key not in payload:
            continue
        if legacy_key == "lineItems":
            # Verify items list exists and has the same length
            items_key = platform_key
            assert items_key in result, "Translated items missing from output"
            assert len(result[items_key]) == len(
                payload[legacy_key]
            ), "Item count mismatch - data may have been lost"
        else:
            assert platform_key in result, f"Mapped field '{platform_key}' missing from output"
            assert result[platform_key] == payload[legacy_key], (
                f"Data loss detected: {legacy_key}={payload[legacy_key]!r} "
                f"not preserved in {platform_key}={result.get(platform_key)!r}"
            )
