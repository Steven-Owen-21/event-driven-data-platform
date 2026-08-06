# Data Pipeline Architecture

## Overview

The data lake pipeline transforms raw JSON events into optimised Parquet format, stores them in a partitioned S3 structure, catalogues them via Glue Crawlers, and exposes them for serverless SQL analytics through Athena — plus natural language queries via the Bedrock RAG service.

## Data Pipeline Diagram

```mermaid
graph LR
    subgraph "Ingestion"
        EB[EventBridge<br/>ecommerce-analytics bus]
        SQS[SQS Queues<br/>Per event type]
        LC[Lambda Consumers<br/>Write raw JSON]
    end

    subgraph "Raw Storage"
        S3R[S3: Raw Events<br/>Versioning enabled<br/>SSE-S3 encryption<br/>Glacier after 90 days]
    end

    subgraph "Transformation"
        TL[Transformation Lambda<br/>Schema validation<br/>JSON → Parquet conversion<br/>Partition path generation]
        ERR[S3: Error Prefix<br/>Invalid events +<br/>validation details]
    end

    subgraph "Processed Storage"
        S3P[S3: Processed Data<br/>Apache Parquet format<br/>Intelligent-Tiering<br/>Partitioned by date + type]
    end

    subgraph "Cataloguing"
        GC[Glue Crawlers<br/>Daily schedule<br/>Raw + Processed prefixes]
        DC[Glue Data Catalog<br/>Database: ecommerce_analytics<br/>Tables: orders, payments,<br/>shipments, inventory]
    end

    subgraph "Analytics"
        ATH[Athena Workgroup<br/>analytics<br/>100MB scan limit<br/>Results → S3]
        SQL[Named SQL Queries<br/>Daily volume<br/>Revenue by category<br/>Avg order value<br/>Fulfilment latency]
    end

    subgraph "AI Query Layer"
        API[API Gateway<br/>REST endpoint]
        AI[AI Query Service Lambda<br/>RAG pattern]
        BDK[Amazon Bedrock<br/>Claude model]
    end

    subgraph "Query Results"
        S3Q[S3: Query Results<br/>Delete after 7 days]
    end

    EB --> SQS --> LC --> S3R
    S3R --> TL
    TL -->|Valid events| S3P
    TL -->|Invalid events| ERR
    S3P --> GC
    S3R --> GC
    GC --> DC
    DC --> ATH
    ATH --> S3Q
    SQL --> ATH
    API --> AI
    AI -->|Schema context| DC
    AI -->|NL → SQL| BDK
    AI -->|Execute query| ATH
    BDK -->|Summarise results| AI
```

## Transformation Detail

```mermaid
graph TD
    subgraph "Transformation Lambda Processing"
        IN[Raw JSON Event<br/>from S3 raw bucket]
        VAL{Schema<br/>Validation}
        VAL -->|Pass| CONV[Convert to Parquet<br/>via PyArrow]
        VAL -->|Fail| ERRW[Write to Error Prefix<br/>with validation details]
        CONV --> PATH[Generate Partition Path<br/>year=YYYY/month=MM/<br/>day=DD/event_type=TYPE/]
        PATH --> WRITE[Write Parquet to S3<br/>Processed bucket]
    end
```

## Partition Structure

```
s3://processed-data-bucket/
├── year=2024/
│   ├── month=01/
│   │   ├── day=15/
│   │   │   ├── event_type=order.placed/
│   │   │   │   ├── batch_001.parquet
│   │   │   │   └── batch_002.parquet
│   │   │   ├── event_type=payment.processed/
│   │   │   │   └── batch_001.parquet
│   │   │   ├── event_type=order.shipped/
│   │   │   │   └── batch_001.parquet
│   │   │   └── event_type=inventory.updated/
│   │   │       └── batch_001.parquet
│   │   ├── day=16/
│   │   │   └── ...
│   │   └── ...
│   └── month=02/
│       └── ...
└── year=2025/
    └── ...
```

## Parquet Schema

| Column | Parquet Type | Partition Key | Description |
|--------|-------------|---------------|-------------|
| event_id | STRING | No | Unique event identifier |
| event_type | STRING | Yes | Domain event type (order.placed, etc.) |
| order_id | STRING | No | Associated order reference |
| customer_id | STRING | No | Customer reference |
| customer_tier | STRING | No | bronze / silver / gold / platinum |
| total_value | DOUBLE | No | Order value in GBP |
| currency | STRING | No | Currency code (GBP, EUR, USD) |
| item_count | INT32 | No | Number of line items |
| source_region | STRING | No | Originating AWS region |
| timestamp | TIMESTAMP | No | Event timestamp (ISO 8601) |
| year | INT32 | Yes | Partition: extracted from timestamp |
| month | INT32 | Yes | Partition: extracted from timestamp |
| day | INT32 | Yes | Partition: extracted from timestamp |

## S3 Bucket Lifecycle Policies

| Bucket | Policy | Purpose |
|--------|--------|---------|
| Raw Events | Glacier Deep Archive after 90 days | Cost-optimise infrequently accessed historical data |
| Processed Data | Intelligent-Tiering | Automatic tier movement based on access patterns |
| Query Results | Delete after 7 days | Ephemeral query outputs, regenerable on demand |
| Error Prefix | No lifecycle (manual review) | Requires operator investigation |

## Glue Data Catalog

The Glue Data Catalog provides a centralised metadata repository:

- **Database:** `ecommerce_analytics`
- **Tables:** `orders`, `payments`, `shipments`, `inventory`
- **Crawler schedule:** Daily (captures new partitions)
- **Schema inference:** Automatic from Parquet column metadata

## Athena Query Configuration

| Setting | Value | Rationale |
|---------|-------|-----------|
| Workgroup | `analytics` | Isolated cost tracking |
| Result location | S3 query results bucket | Centralised, lifecycle-managed |
| Per-query scan limit | 100 MB | Cost protection for AI-generated queries |
| Output format | JSON or CSV (configurable) | Flexibility for downstream consumers |

## AI Query Flow (RAG Pattern)

```mermaid
sequenceDiagram
    participant User
    participant API as API Gateway
    participant Lambda as AI Query Service
    participant Bedrock as Bedrock (Claude)
    participant Athena
    participant S3 as S3 Results

    User->>API: POST /query {"question": "What was yesterday's revenue?"}
    API->>Lambda: Invoke
    Lambda->>Lambda: Construct prompt with schema context + examples
    Lambda->>Bedrock: Generate SQL from natural language
    Bedrock-->>Lambda: SELECT SUM(total_value) FROM orders WHERE...
    Lambda->>Lambda: Validate scan estimate < 100MB
    Lambda->>Athena: Execute generated SQL
    Athena->>S3: Write results
    Athena-->>Lambda: Query results
    Lambda->>Bedrock: Summarise results in natural language
    Bedrock-->>Lambda: "Yesterday's total revenue was £12,450.00 across 47 orders"
    Lambda-->>API: {"sql": "...", "results": [...], "summary": "..."}
    API-->>User: JSON response
```
