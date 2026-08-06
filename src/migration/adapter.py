"""Migration Adapter implementing the Strangler Fig pattern.

Accepts legacy REST API requests via API Gateway and translates them into
platform-native EventBridge events using a configurable field mapping.
Unmapped fields are preserved in metadata.legacy_fields for audit purposes.

Requirements: 9.1, 9.2, 9.3, 9.4
"""

import json
import logging
import time
from pathlib import Path
from typing import Any

import boto3

logger = logging.getLogger(__name__)

# Default path to field mapping configuration
_DEFAULT_MAPPING_PATH = Path(__file__).parent / "field_mapping.json"


class TranslationError(Exception):
    """Raised when a legacy request cannot be translated to platform schema.

    Attributes:
        message: Human-readable error description.
        missing_fields: List of required mapped fields that were absent.
    """

    def __init__(self, message: str, missing_fields: list[str] | None = None):
        self.missing_fields = missing_fields or []
        super().__init__(message)


class MigrationAdapter:
    """Translates legacy REST requests to platform EventBridge events.

    Implements the Strangler Fig pattern by accepting legacy-format JSON
    payloads and mapping them to the platform event schema via a configurable
    JSON field mapping file.

    Args:
        field_mapping: Dictionary containing 'mappings' and 'item_mappings' keys.
        event_bus_name: EventBridge bus name for publishing translated events.
        cloudwatch_client: Optional boto3 CloudWatch client for metrics.
        eventbridge_client: Optional boto3 EventBridge client for publishing.
    """

    METRICS_NAMESPACE = "EcommerceAnalytics/Migration"

    def __init__(
        self,
        field_mapping: dict[str, Any],
        event_bus_name: str = "ecommerce-analytics",
        cloudwatch_client: Any | None = None,
        eventbridge_client: Any | None = None,
    ):
        # Support both 'mappings' (design doc) and 'field_mappings' (config file) keys
        self._mappings: dict[str, str] = field_mapping.get(
            "mappings", field_mapping.get("field_mappings", {})
        )
        self._item_mappings: dict[str, str] = field_mapping.get("item_mappings", {})
        self._mapping_version: str = field_mapping.get("mapping_version", "unknown")
        self._event_type_mappings: dict[str, str] = field_mapping.get("event_type_mappings", {})
        self._event_bus_name = event_bus_name
        self._cloudwatch = cloudwatch_client or boto3.client("cloudwatch")
        self._eventbridge = eventbridge_client or boto3.client("events")

    @classmethod
    def from_mapping_file(
        cls,
        mapping_path: Path | None = None,
        event_bus_name: str = "ecommerce-analytics",
        cloudwatch_client: Any | None = None,
        eventbridge_client: Any | None = None,
    ) -> "MigrationAdapter":
        """Create a MigrationAdapter from a JSON mapping file.

        Args:
            mapping_path: Path to field_mapping.json. Defaults to bundled file.
            event_bus_name: EventBridge bus name.
            cloudwatch_client: Optional CloudWatch client.
            eventbridge_client: Optional EventBridge client.

        Returns:
            Configured MigrationAdapter instance.
        """
        path = mapping_path or _DEFAULT_MAPPING_PATH
        with open(path) as f:
            field_mapping = json.load(f)
        return cls(
            field_mapping=field_mapping,
            event_bus_name=event_bus_name,
            cloudwatch_client=cloudwatch_client,
            eventbridge_client=eventbridge_client,
        )

    def translate(self, legacy_request: dict[str, Any]) -> dict[str, Any]:
        """Translate a legacy-format request to platform event schema.

        Maps legacy field names to platform schema fields using the configured
        mapping. Any fields in the legacy request that are not in the mapping
        are preserved in metadata.legacy_fields.

        Args:
            legacy_request: Dictionary with legacy field names and values.

        Returns:
            Dictionary in platform event schema format with metadata.

        Raises:
            TranslationError: If required mapped fields are missing.
        """
        translated: dict[str, Any] = {}
        legacy_fields: dict[str, Any] = {}

        # Track which legacy keys have been mapped
        mapped_keys: set[str] = set()

        # Apply top-level field mappings
        for legacy_key, platform_key in self._mappings.items():
            if legacy_key in legacy_request:
                value = legacy_request[legacy_key]

                # Special handling for line items - translate nested fields
                if legacy_key == "lineItems" and isinstance(value, list):
                    translated[platform_key] = self._translate_items(value)
                else:
                    translated[platform_key] = value

                mapped_keys.add(legacy_key)

        # Collect unmapped fields into metadata.legacy_fields
        for key, value in legacy_request.items():
            if key not in mapped_keys:
                legacy_fields[key] = value

        # Attach metadata with legacy fields and mapping version
        translated["metadata"] = {
            "legacy_fields": legacy_fields,
            "mapping_version": self._mapping_version,
            "source": "migration_adapter",
        }

        return translated

    def _translate_items(self, legacy_items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Translate legacy line item fields to platform item schema.

        Args:
            legacy_items: List of item dictionaries with legacy field names.

        Returns:
            List of item dictionaries with platform field names.
        """
        translated_items: list[dict[str, Any]] = []

        for item in legacy_items:
            translated_item: dict[str, Any] = {}
            item_legacy_fields: dict[str, Any] = {}
            mapped_item_keys: set[str] = set()

            for legacy_key, platform_key in self._item_mappings.items():
                if legacy_key in item:
                    translated_item[platform_key] = item[legacy_key]
                    mapped_item_keys.add(legacy_key)

            # Preserve unmapped item fields
            for key, value in item.items():
                if key not in mapped_item_keys:
                    item_legacy_fields[key] = value

            if item_legacy_fields:
                translated_item["_legacy_fields"] = item_legacy_fields

            translated_items.append(translated_item)

        return translated_items

    def handle_request(self, api_event: dict[str, Any]) -> dict[str, Any]:
        """API Gateway Lambda handler for legacy migration requests.

        Parses the incoming API Gateway event, translates the legacy payload,
        publishes the translated event to EventBridge, and emits metrics.

        Args:
            api_event: API Gateway proxy event dictionary.

        Returns:
            API Gateway proxy response dictionary with statusCode and body.
        """
        start_time = time.time()
        success = False

        try:
            # Parse request body
            body = api_event.get("body", "")
            if isinstance(body, str):
                try:
                    legacy_payload = json.loads(body)
                except json.JSONDecodeError as e:
                    return self._error_response(400, f"Invalid JSON body: {str(e)}")
            else:
                legacy_payload = body

            if not isinstance(legacy_payload, dict):
                return self._error_response(400, "Request body must be a JSON object")

            # Translate legacy format to platform schema
            translated_event = self.translate(legacy_payload)

            # Determine event type using event_type_mappings if available
            raw_event_type = legacy_payload.get("eventType", "")
            event_type = (
                self._event_type_mappings.get(raw_event_type, raw_event_type) or "order.placed"
            )

            # Publish to EventBridge
            response = self._eventbridge.put_events(
                Entries=[
                    {
                        "Source": "ecommerce.migration",
                        "DetailType": event_type,
                        "Detail": json.dumps(translated_event, default=str),
                        "EventBusName": self._event_bus_name,
                    }
                ]
            )

            failed_count = response.get("FailedEntryCount", 0)
            if failed_count > 0:
                error_entry = response["Entries"][0]
                logger.error(
                    "EventBridge publish failed after translation",
                    extra={
                        "error_code": error_entry.get("ErrorCode"),
                        "error_message": error_entry.get("ErrorMessage"),
                    },
                )
                return self._error_response(
                    502,
                    "Failed to publish translated event to EventBridge",
                )

            event_id = response["Entries"][0].get("EventId", "")
            success = True

            logger.info(
                "Legacy event translated and published",
                extra={
                    "event_id": event_id,
                    "event_type": event_type,
                    "mapping_version": self._mapping_version,
                    "unmapped_field_count": len(
                        translated_event.get("metadata", {}).get("legacy_fields", {})
                    ),
                },
            )

            return {
                "statusCode": 200,
                "headers": {"Content-Type": "application/json"},
                "body": json.dumps(
                    {
                        "message": "Legacy event translated and published",
                        "event_id": event_id,
                        "event_type": event_type,
                        "translated_fields": len(self._mappings),
                        "unmapped_fields": list(
                            translated_event.get("metadata", {}).get("legacy_fields", {}).keys()
                        ),
                    }
                ),
            }

        except TranslationError as e:
            logger.warning(
                "Translation failed",
                extra={
                    "error": str(e),
                    "missing_fields": e.missing_fields,
                },
            )
            return self._error_response(400, str(e))

        except Exception as e:
            logger.exception("Unexpected error in migration adapter")
            return self._error_response(500, f"Internal error: {str(e)}")

        finally:
            # Emit metrics regardless of outcome
            latency_ms = (time.time() - start_time) * 1000
            self._emit_metrics(success=success, latency_ms=latency_ms)

    def _emit_metrics(self, success: bool, latency_ms: float) -> None:
        """Emit CloudWatch metrics for the translation operation.

        Emits:
            - translation_success_count / translation_failure_count
            - translation_latency_ms
            - legacy_event_count (incremented on every call)
        """
        try:
            metric_data: list[dict[str, Any]] = []

            # Success/failure count
            if success:
                metric_data.append(
                    {
                        "MetricName": "translation_success_count",
                        "Value": 1.0,
                        "Unit": "Count",
                        "Dimensions": [
                            {"Name": "Service", "Value": "MigrationAdapter"},
                        ],
                    }
                )
            else:
                metric_data.append(
                    {
                        "MetricName": "translation_failure_count",
                        "Value": 1.0,
                        "Unit": "Count",
                        "Dimensions": [
                            {"Name": "Service", "Value": "MigrationAdapter"},
                        ],
                    }
                )

            # Latency
            metric_data.append(
                {
                    "MetricName": "translation_latency_ms",
                    "Value": latency_ms,
                    "Unit": "Milliseconds",
                    "Dimensions": [
                        {"Name": "Service", "Value": "MigrationAdapter"},
                    ],
                }
            )

            # Legacy event count (every request through the adapter is a legacy event)
            metric_data.append(
                {
                    "MetricName": "legacy_event_count",
                    "Value": 1.0,
                    "Unit": "Count",
                    "Dimensions": [
                        {"Name": "Service", "Value": "MigrationAdapter"},
                    ],
                }
            )

            self._cloudwatch.put_metric_data(
                Namespace=self.METRICS_NAMESPACE,
                MetricData=metric_data,
            )

        except Exception:
            # Metrics emission should never cause request failure
            logger.exception("Failed to emit migration metrics")

    @staticmethod
    def _error_response(status_code: int, message: str) -> dict[str, Any]:
        """Build an API Gateway error response.

        Args:
            status_code: HTTP status code.
            message: Error message.

        Returns:
            API Gateway proxy response dictionary.
        """
        return {
            "statusCode": status_code,
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"error": message}),
        }


# --- Lambda Handler ---


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """AWS Lambda handler for the Migration Adapter.

    Loads field mapping from bundled JSON, creates the adapter, and
    processes the API Gateway request.

    Args:
        event: API Gateway proxy integration event.
        context: Lambda context object.

    Returns:
        API Gateway proxy response.
    """
    adapter = MigrationAdapter.from_mapping_file()
    return adapter.handle_request(event)
