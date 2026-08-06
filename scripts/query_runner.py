#!/usr/bin/env python3
"""Athena Query Runner Utility.

Executes named Athena queries from the queries/ directory and formats
results as JSON or CSV. Supports dry-run mode for inspecting SQL without
execution, and configurable workgroup/database/output-location settings.

Usage:
    python scripts/query_runner.py daily_order_volume --format json
    python scripts/query_runner.py revenue_by_category --format csv --output results.csv
    python scripts/query_runner.py avg_order_value_trends --dry-run
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import time
from pathlib import Path
from typing import Any

import boto3


# Default configuration
DEFAULT_DATABASE = "ecommerce_analytics"
DEFAULT_WORKGROUP = "analytics"
DEFAULT_OUTPUT_LOCATION = "s3://query-results/"
QUERIES_DIR = Path(__file__).resolve().parent.parent / "queries"
POLL_INTERVAL_SECONDS = 1.0
MAX_POLL_ATTEMPTS = 300  # 5 minutes at 1s intervals


def get_query_path(query_name: str) -> Path:
    """Resolve a query name to its SQL file path.

    Args:
        query_name: Name of the query (without .sql extension).

    Returns:
        Path to the SQL file.

    Raises:
        FileNotFoundError: If the query file does not exist.
    """
    query_file = QUERIES_DIR / f"{query_name}.sql"
    if not query_file.exists():
        available = [f.stem for f in QUERIES_DIR.glob("*.sql")]
        raise FileNotFoundError(
            f"Query '{query_name}' not found at {query_file}.\n"
            f"Available queries: {', '.join(sorted(available))}"
        )
    return query_file


def read_query(query_path: Path) -> str:
    """Read SQL content from a query file.

    Args:
        query_path: Path to the .sql file.

    Returns:
        SQL query string.
    """
    return query_path.read_text(encoding="utf-8").strip()


def start_query_execution(
    client: Any,
    sql: str,
    database: str,
    workgroup: str,
    output_location: str,
) -> str:
    """Start an Athena query execution.

    Args:
        client: boto3 Athena client.
        sql: SQL query string to execute.
        database: Glue database to query against.
        workgroup: Athena workgroup name.
        output_location: S3 location for query results.

    Returns:
        Query execution ID.
    """
    params: dict[str, Any] = {
        "QueryString": sql,
        "QueryExecutionContext": {"Database": database},
        "WorkGroup": workgroup,
    }
    # Only set ResultConfiguration if output_location is provided;
    # workgroup may already define the output location.
    if output_location:
        params["ResultConfiguration"] = {"OutputLocation": output_location}

    response = client.start_query_execution(**params)
    execution_id: str = response["QueryExecutionId"]
    return execution_id


def wait_for_completion(client: Any, execution_id: str) -> dict[str, Any]:
    """Poll Athena until query execution completes or fails.

    Args:
        client: boto3 Athena client.
        execution_id: Athena query execution ID.

    Returns:
        Query execution response dict.

    Raises:
        RuntimeError: If the query fails or is cancelled.
        TimeoutError: If polling exceeds maximum attempts.
    """
    for _ in range(MAX_POLL_ATTEMPTS):
        response = client.get_query_execution(QueryExecutionId=execution_id)
        status = response["QueryExecution"]["Status"]
        state: str = status["State"]

        if state == "SUCCEEDED":
            result: dict[str, Any] = response
            return result
        elif state in ("FAILED", "CANCELLED"):
            reason = status.get("StateChangeReason", "Unknown error")
            raise RuntimeError(
                f"Query {state.lower()}: {reason}\n"
                f"Execution ID: {execution_id}"
            )

        time.sleep(POLL_INTERVAL_SECONDS)

    raise TimeoutError(
        f"Query did not complete within {MAX_POLL_ATTEMPTS * POLL_INTERVAL_SECONDS}s.\n"
        f"Execution ID: {execution_id}"
    )


def fetch_results(client: Any, execution_id: str) -> list[dict[str, Any]]:
    """Fetch all result rows from a completed Athena query.

    Args:
        client: boto3 Athena client.
        execution_id: Athena query execution ID.

    Returns:
        List of row dicts with column names as keys.
    """
    rows: list[dict[str, Any]] = []
    paginator = client.get_paginator("get_query_results")

    first_page = True
    for page in paginator.paginate(QueryExecutionId=execution_id):
        result_set = page["ResultSet"]
        columns = [
            col["Label"] if "Label" in col else col["Name"]
            for col in result_set["ResultSetMetadata"]["ColumnInfo"]
        ]

        for row in result_set["Rows"]:
            # Skip header row (first row of first page)
            if first_page:
                first_page = False
                continue

            values = [
                datum.get("VarCharValue", None) for datum in row["Data"]
            ]
            rows.append(dict(zip(columns, values)))

    return rows


def format_json(rows: list[dict[str, Any]]) -> str:
    """Format query results as JSON.

    Args:
        rows: List of row dicts.

    Returns:
        JSON-formatted string.
    """
    return json.dumps(rows, indent=2, default=str)


def format_csv(rows: list[dict[str, Any]]) -> str:
    """Format query results as CSV.

    Args:
        rows: List of row dicts.

    Returns:
        CSV-formatted string.
    """
    if not rows:
        return ""

    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser.

    Returns:
        Configured ArgumentParser instance.
    """
    parser = argparse.ArgumentParser(
        description="Execute named Athena queries and format results.",
        epilog=(
            "Examples:\n"
            "  %(prog)s daily_order_volume --format json\n"
            "  %(prog)s revenue_by_category --format csv --output results.csv\n"
            "  %(prog)s avg_order_value_trends --dry-run\n"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "query_name",
        help="Name of the query to execute (without .sql extension).",
    )
    parser.add_argument(
        "--format",
        choices=["json", "csv"],
        default="json",
        dest="output_format",
        help="Output format for query results (default: json).",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Output file path. If not specified, prints to stdout.",
    )
    parser.add_argument(
        "--database",
        type=str,
        default=DEFAULT_DATABASE,
        help=f"Glue database name (default: {DEFAULT_DATABASE}).",
    )
    parser.add_argument(
        "--workgroup",
        type=str,
        default=DEFAULT_WORKGROUP,
        help=f"Athena workgroup name (default: {DEFAULT_WORKGROUP}).",
    )
    parser.add_argument(
        "--output-location",
        type=str,
        default=DEFAULT_OUTPUT_LOCATION,
        help=f"S3 output location for query results (default: {DEFAULT_OUTPUT_LOCATION}).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the SQL query without executing it.",
    )
    return parser


def run(args: argparse.Namespace) -> int:
    """Execute the query runner with parsed arguments.

    Args:
        args: Parsed CLI arguments.

    Returns:
        Exit code (0 for success, 1 for failure).
    """
    try:
        query_path = get_query_path(args.query_name)
        sql = read_query(query_path)
    except FileNotFoundError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1

    # Dry-run mode: just print the SQL
    if args.dry_run:
        print(f"-- Query: {args.query_name}")
        print(f"-- Database: {args.database}")
        print(f"-- Workgroup: {args.workgroup}")
        print(f"-- Output Location: {args.output_location}")
        print()
        print(sql)
        return 0

    # Execute the query
    try:
        client = boto3.client("athena")

        print(
            f"Executing query '{args.query_name}' against database "
            f"'{args.database}' (workgroup: {args.workgroup})...",
            file=sys.stderr,
        )

        execution_id = start_query_execution(
            client=client,
            sql=sql,
            database=args.database,
            workgroup=args.workgroup,
            output_location=args.output_location,
        )
        print(f"Query execution ID: {execution_id}", file=sys.stderr)

        wait_for_completion(client, execution_id)
        print("Query completed successfully.", file=sys.stderr)

        rows = fetch_results(client, execution_id)
        print(f"Fetched {len(rows)} row(s).", file=sys.stderr)

    except (RuntimeError, TimeoutError) as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1
    except Exception as e:
        print(f"Unexpected error: {e}", file=sys.stderr)
        return 1

    # Format results
    if args.output_format == "json":
        formatted = format_json(rows)
    else:
        formatted = format_csv(rows)

    # Output results
    if args.output:
        output_path = Path(args.output)
        output_path.write_text(formatted, encoding="utf-8")
        print(f"Results written to {output_path}", file=sys.stderr)
    else:
        print(formatted)

    return 0


def main() -> None:
    """CLI entry point."""
    parser = build_parser()
    args = parser.parse_args()
    sys.exit(run(args))


if __name__ == "__main__":
    main()
