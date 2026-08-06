# ADR-004: Data Lake Storage Format

## Status

Accepted

## Context

The data lake stores processed e-commerce events for analytical queries via Athena. The storage format directly impacts:

- **Query performance** — How much data Athena must scan per query
- **Storage cost** — Compression ratio and file size on S3
- **Schema evolution** — Ability to add/remove columns over time
- **Tool compatibility** — Support across Glue, Athena, Spark, and other analytics tools

The candidate formats are:

1. **Apache Parquet** — Columnar, compressed, self-describing schema, Hadoop ecosystem standard
2. **JSON (newline-delimited)** — Human-readable, schema-flexible, widely supported
3. **CSV** — Simple tabular format, universally understood
4. **Apache ORC** — Columnar (Hive-optimised), compressed, predicate pushdown support

## Decision

We will use **Apache Parquet** as the storage format for processed events in the data lake.

## Consequences

### Positive

- **Columnar storage reduces scan cost:** Athena charges per bytes scanned ($5 per TB). Parquet's columnar format means queries touching 3 of 12 columns scan ~25% of the data compared to row-based formats (JSON, CSV). For our event data, this typically yields 60-80% cost reduction per query.
- **Compression:** Parquet uses efficient encoding (dictionary, run-length, delta) and compression (Snappy by default). Our event data compresses to ~15-20% of equivalent JSON size, directly reducing storage costs.
- **Schema evolution:** Parquet supports adding new columns without rewriting existing files. As the platform evolves (new event fields, new metrics), historical data remains queryable without migration.
- **Native Athena support:** Athena reads Parquet natively with predicate pushdown (filter evaluation at the storage layer) and column projection. No SerDe configuration required.
- **Glue Crawler compatibility:** Glue Crawlers automatically infer Parquet schemas, including nested structures and partition columns.
- **Type safety:** Parquet enforces typed columns (INT32, DOUBLE, TIMESTAMP, STRING), preventing data quality issues that plague JSON/CSV (e.g., "123" vs 123).
- **PyArrow integration:** Python's PyArrow library provides efficient Parquet read/write, aligning with our Lambda runtime choice.
- **Industry standard:** Parquet is the de facto standard for data lakes on AWS. Using it demonstrates awareness of current best practices.

### Negative

- **Not human-readable:** Unlike JSON or CSV, Parquet files cannot be inspected with text tools. Debugging requires PyArrow, pandas, or the Athena Console. Mitigated by retaining raw JSON in the raw events bucket.
- **Write overhead:** Converting JSON events to Parquet requires a transformation step (our Transformation Lambda). JSON storage would eliminate this step. However, the transformation provides schema validation as a side effect.
- **Small file problem:** Parquet is most efficient with files >128MB. Our event-driven architecture produces many small files (one per Lambda invocation batch). Mitigated by batching within the Transformation Lambda and potential future compaction jobs.
- **Learning curve:** Team members unfamiliar with columnar formats may initially find debugging harder. Offset by comprehensive documentation and the raw JSON fallback.

### Format Comparison

| Criterion | Parquet | JSON (NDJSON) | CSV | ORC |
|-----------|---------|---------------|-----|-----|
| Compression ratio | Excellent (~5:1) | Poor (~1.5:1) | Poor (~1.5:1) | Excellent (~5:1) |
| Column projection | Native | Full scan | Full scan | Native |
| Predicate pushdown | Yes | No | No | Yes |
| Schema evolution | Add columns | Flexible | Rigid | Add columns |
| Athena cost (typical) | Low (column scan) | High (full scan) | High (full scan) | Low (column scan) |
| Human-readable | No | Yes | Yes | No |
| Nested data support | Yes (nested groups) | Yes (native) | No | Yes (structs) |
| Python ecosystem | PyArrow, pandas | stdlib json | stdlib csv | Limited |
| Glue Crawler support | Excellent | Good | Good | Excellent |
| Athena SerDe required | No (native) | Yes (OpenX) | Yes (LazySimple) | No (native) |

### Why Not ORC?

ORC and Parquet are both columnar with similar compression and query performance. We chose Parquet because:
- Parquet has broader ecosystem support outside the Hadoop/Hive ecosystem
- PyArrow (our Python library) has first-class Parquet support
- Athena documentation and examples predominantly use Parquet
- Parquet is the more common choice in AWS analytics architectures
- ORC's advantages (ACID transactions, Hive compatibility) are not needed here

### Partitioning Strategy

Parquet files are partitioned by `year/month/day/event_type`:

```
s3://processed/year=2024/month=01/day=15/event_type=order.placed/*.parquet
```

This enables:
- **Time-range queries** scan only relevant date partitions
- **Event-type queries** skip unrelated event data entirely
- **Combined filters** (e.g., "orders in January") touch minimal data

### Cost Impact Example

Query: "Total revenue yesterday" (scanning 1 day of order events)

| Format | Data scanned | Athena cost | Storage/month (10K events/day) |
|--------|-------------|-------------|-------------------------------|
| Parquet (columnar) | ~2 MB | $0.00001 | ~$0.05 |
| JSON (full scan) | ~15 MB | $0.00008 | ~$0.35 |
| CSV (full scan) | ~12 MB | $0.00006 | ~$0.28 |

*At scale (1M events/day), the cost differential becomes material — Parquet saves ~80% on both storage and query costs.*
