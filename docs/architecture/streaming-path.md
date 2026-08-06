# Real-Time Streaming Path Architecture

## Overview

The streaming path provides real-time analytics alongside the batch data pipeline. EventBridge routes events to a Kinesis Data Stream, which triggers a Lambda aggregator computing tumbling-window metrics (1-minute and 5-minute). Aggregated results are written to DynamoDB with a 24-hour TTL, serving as the data source for real-time dashboards.

## Streaming Path Diagram

```mermaid
graph LR
    subgraph "Event Source"
        EB[EventBridge<br/>ecommerce-analytics bus]
        RULE[Routing Rule<br/>order.placed → Kinesis]
    end

    subgraph "Stream Ingestion"
        KDS[Kinesis Data Stream<br/>On-demand capacity<br/>Shard auto-scaling]
    end

    subgraph "Stream Processing"
        KLC[Lambda: Stream Aggregator<br/>Batch size: 100<br/>Batching window: 10s<br/>Parallelisation factor: 2]
    end

    subgraph "Aggregation Logic"
        W1[1-Minute Tumbling Window<br/>order_count<br/>total_revenue<br/>avg_order_value]
        W5[5-Minute Tumbling Window<br/>order_count<br/>total_revenue<br/>avg_order_value]
    end

    subgraph "Real-Time Storage"
        DDB[DynamoDB Table<br/>Partition: window_key<br/>Sort: metric_type<br/>TTL: 24 hours]
    end

    subgraph "Consumers"
        DASH[Real-Time Dashboard<br/>Query by window_key]
        ALERT[Alerting System<br/>Threshold monitoring]
    end

    EB --> RULE --> KDS
    KDS --> KLC
    KLC --> W1
    KLC --> W5
    W1 --> DDB
    W5 --> DDB
    DDB --> DASH
    DDB --> ALERT
```

## Detailed Processing Flow

```mermaid
sequenceDiagram
    participant EB as EventBridge
    participant KDS as Kinesis Stream
    participant Lambda as Aggregator Lambda
    participant DDB as DynamoDB

    EB->>KDS: Route order.placed events
    
    Note over KDS: Buffers records<br/>batch size: 100<br/>or window: 10s

    KDS->>Lambda: Invoke with batch of records
    
    Lambda->>Lambda: Deserialise records
    
    alt Poisoned Record
        Lambda->>Lambda: Log record details
        Lambda->>Lambda: Skip record, continue batch
    end

    Lambda->>Lambda: Assign events to time windows<br/>(using event timestamp)
    Lambda->>Lambda: Compute 1-min aggregations
    Lambda->>Lambda: Compute 5-min aggregations
    
    Lambda->>DDB: Write 1-min metrics (TTL: 24h)
    Lambda->>DDB: Write 5-min metrics (TTL: 24h)
```

## Kinesis Configuration

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| Capacity mode | On-demand | No capacity planning needed, pay per use |
| Retention | 24 hours (default) | Sufficient for reprocessing after failures |
| Encryption | SSE (AWS managed) | Data protection at rest |

## Lambda Event Source Mapping

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| Batch size | 100 | Maximise records per invocation for efficiency |
| Batching window | 10 seconds | Bound latency while allowing batch accumulation |
| Parallelisation factor | 2 | Process multiple batches per shard concurrently |
| Starting position | LATEST | Process new records only (historical via batch pipeline) |
| Bisect on error | Enabled | Isolate poisoned records by splitting failed batches |
| Max retry attempts | 3 | Prevent infinite retry loops |

## Aggregation Windows

```mermaid
gantt
    title Tumbling Window Example (1-minute)
    dateFormat HH:mm:ss
    axisFormat %H:%M:%S

    section Window 1
    10:00:00 - 10:01:00    :w1, 10:00:00, 60s
    
    section Window 2
    10:01:00 - 10:02:00    :w2, 10:01:00, 60s
    
    section Window 3
    10:02:00 - 10:03:00    :w3, 10:02:00, 60s
```

**Window assignment** uses the event timestamp (not processing time) to ensure:
- Late-arriving events are assigned to the correct historical window
- Reprocessing produces identical results (idempotent)
- No double-counting from Lambda retries

## DynamoDB Table Schema

| Attribute | Type | Key | Example |
|-----------|------|-----|---------|
| window_key | String | Partition Key | `1min_2024-01-15T10:30` |
| metric_type | String | Sort Key | `order_count`, `total_revenue`, `avg_order_value` |
| value | Number | — | `47`, `12450.00`, `264.89` |
| event_count | Number | — | `47` |
| window_start | String (ISO 8601) | — | `2024-01-15T10:30:00Z` |
| window_end | String (ISO 8601) | — | `2024-01-15T10:31:00Z` |
| ttl | Number (epoch) | TTL attribute | `1705408200` (24h from write) |

**Key format:** `{window_size}_{window_start_truncated}`
- 1-minute: `1min_2024-01-15T10:30`
- 5-minute: `5min_2024-01-15T10:30`

## Error Handling

| Scenario | Handling | Recovery |
|----------|----------|----------|
| Poisoned record (deserialisation failure) | Log record details, skip, continue batch | Manual investigation of producer |
| DynamoDB write failure | Lambda raises exception, Kinesis retries batch | Automatic retry with checkpointing |
| Lambda timeout | Kinesis retries from last checkpoint | Idempotent writes prevent duplication |
| Shard iterator expiration | Event source mapping handles re-attachment | Automatic by AWS |

## Metrics Computed

| Metric | Calculation | Windows |
|--------|-------------|---------|
| order_count | `COUNT(events)` | 1-min, 5-min |
| total_revenue | `SUM(total_value)` | 1-min, 5-min |
| avg_order_value | `total_revenue / order_count` | 1-min, 5-min |

## Comparison with Batch Path

| Aspect | Streaming (Kinesis) | Batch (S3 → Glue → Athena) |
|--------|--------------------|-----------------------------|
| Latency | Seconds | Hours (daily crawl) |
| Data format | DynamoDB items | Parquet files |
| Query pattern | Point lookups by window | Ad-hoc SQL over full history |
| Retention | 24 hours (TTL) | Indefinite (lifecycle-managed) |
| Cost model | Per-record + Lambda | Per-scan (Athena) |
| Use case | Real-time dashboards, alerts | Historical analysis, reporting |

See [ADR-002: Queue vs Stream](adr/002-queue-vs-stream.md) for the full decision analysis.
