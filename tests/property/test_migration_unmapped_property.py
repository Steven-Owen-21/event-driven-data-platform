"""Property test for migration unmapped field preservation.

Feature: event-driven-data-platform, Property 11: Migration Unmapped Field Preservation

For any legacy REST request containing fields that do not appear in the configured
field mapping, the Migration_Adapter SHALL include all unmapped field names and their
values in the `metadata.legacy_fields` object of the translated event, preserving
them for audit purposes.

**Validates: Requirements 9.3**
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
_MAPPED_KEYS = set(_MAPPINGS.keys())


# --- Hypothesis Strategies ---

# Strategy for generating unmapped field names (must not collide with mapped keys)
_unmapped_field_name_strategy = st.text(
    alphabet=st.characters(whitelist_categories=("L", "N", "Pd"), whitelist_characters="_"),
    min_size=1,
    max_size=30,
).filter(lambda name: name not in _MAPPED_KEYS)

# Strategy for generating JSON-compatible scalar values
_json_scalar_strategy = st.one_of(
    st.text(min_size=0, max_size=100),
    st.integers(min_value=-1_000_000, max_value=1_000_000),
    st.floats(min_value=-1e6, max_value=1e6, allow_nan=False, allow_infinity=False),
    st.booleans(),
)

# Strategy for generating JSON-compatible values (including nested structures)
_json_value_strategy = st.recursive(
    _json_scalar_strategy,
    lambda children: st.one_of(
        st.lists(children, min_size=0, max_size=5),
        st.dictionaries(
            keys=st.text(min_size=1, max_size=20),
            values=children,
            min_size=0,
            max_size=5,
        ),
    ),
    max_leaves=10,
)

# Strategy for generating a dictionary of random unmapped extra fields
_extra_fields_strategy = st.dictionaries(
    keys=_unmapped_field_name_strategy,
    values=_json_value_strategy,
    min_size=1,
    max_size=10,
)

# Base legacy payload with some mapped fields present
_base_legacy_payload_strategy = st.fixed_dictionaries(
    {
        "orderNumber": st.text(min_size=1, max_size=20),
        "custRef": st.text(min_size=1, max_size=20),
        "orderTotal": st.floats(
            min_value=0.01, max_value=99999.99, allow_nan=False, allow_infinity=False
        ),
        "curr": st.sampled_from(["GBP", "EUR", "USD"]),
    }
)


def create_adapter() -> MigrationAdapter:
    """Create a MigrationAdapter configured with the project field mapping.

    Only translate() is under test (pure function), so we pass None
    for boto3 clients which are not invoked.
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
@given(
    base_payload=_base_legacy_payload_strategy,
    extra_fields=_extra_fields_strategy,
)
def test_unmapped_field_names_appear_in_legacy_fields(
    base_payload: dict, extra_fields: dict
) -> None:
    """All unmapped field names appear as keys in metadata.legacy_fields.

    For any legacy payload containing extra fields not in the field mapping,
    translating it SHALL produce output where every unmapped field name is
    present as a key in result["metadata"]["legacy_fields"].

    **Validates: Requirements 9.3**
    """
    # Combine base mapped fields with random extra unmapped fields
    payload = {**base_payload, **extra_fields}

    adapter = create_adapter()
    result = adapter.translate(payload)

    legacy_fields = result["metadata"]["legacy_fields"]

    for field_name in extra_fields:
        assert field_name in legacy_fields, (
            f"Unmapped field '{field_name}' not found in metadata.legacy_fields. "
            f"Keys present: {list(legacy_fields.keys())}"
        )


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    base_payload=_base_legacy_payload_strategy,
    extra_fields=_extra_fields_strategy,
)
def test_unmapped_field_values_preserved_exactly(base_payload: dict, extra_fields: dict) -> None:
    """All unmapped field values are preserved exactly in metadata.legacy_fields.

    For any legacy payload containing extra fields with arbitrary JSON-compatible
    values (strings, ints, floats, bools, lists, dicts), translating it SHALL
    preserve each unmapped field's value exactly in result["metadata"]["legacy_fields"].

    **Validates: Requirements 9.3**
    """
    # Combine base mapped fields with random extra unmapped fields
    payload = {**base_payload, **extra_fields}

    adapter = create_adapter()
    result = adapter.translate(payload)

    legacy_fields = result["metadata"]["legacy_fields"]

    for field_name, field_value in extra_fields.items():
        assert legacy_fields[field_name] == field_value, (
            f"Unmapped field '{field_name}' value mismatch: "
            f"input={field_value!r}, output={legacy_fields.get(field_name)!r}"
        )


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    base_payload=_base_legacy_payload_strategy,
    extra_fields=_extra_fields_strategy,
)
def test_only_unmapped_fields_in_legacy_fields(base_payload: dict, extra_fields: dict) -> None:
    """Only unmapped fields appear in metadata.legacy_fields (no mapped fields leak).

    For any legacy payload with both mapped and unmapped fields, the
    metadata.legacy_fields SHALL contain only the unmapped field names —
    no mapped field should appear there.

    **Validates: Requirements 9.3**
    """
    # Combine base mapped fields with random extra unmapped fields
    payload = {**base_payload, **extra_fields}

    adapter = create_adapter()
    result = adapter.translate(payload)

    legacy_fields = result["metadata"]["legacy_fields"]

    for field_name in legacy_fields:
        assert field_name not in _MAPPED_KEYS, (
            f"Mapped field '{field_name}' should NOT appear in metadata.legacy_fields. "
            f"It should be translated to '{_MAPPINGS[field_name]}' instead."
        )


@pytest.mark.property
@settings(max_examples=50, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(
    base_payload=_base_legacy_payload_strategy,
    extra_fields=_extra_fields_strategy,
)
def test_unmapped_field_count_matches(base_payload: dict, extra_fields: dict) -> None:
    """The count of legacy_fields matches the count of unmapped fields in input.

    For any legacy payload, the number of entries in metadata.legacy_fields
    SHALL equal the number of input fields that are not in the mapping.

    **Validates: Requirements 9.3**
    """
    # Combine base mapped fields with random extra unmapped fields
    payload = {**base_payload, **extra_fields}

    adapter = create_adapter()
    result = adapter.translate(payload)

    legacy_fields = result["metadata"]["legacy_fields"]

    # Count unmapped fields in the input payload
    expected_unmapped_count = sum(1 for key in payload if key not in _MAPPED_KEYS)

    assert len(legacy_fields) == expected_unmapped_count, (
        f"Unmapped field count mismatch: expected {expected_unmapped_count}, "
        f"got {len(legacy_fields)}. "
        f"Input keys: {list(payload.keys())}, "
        f"Legacy fields: {list(legacy_fields.keys())}"
    )
