# Event Flow Architecture

## Overview

This document details the event publishing and routing flow through the platform, from event producers through EventBridge to SQS queues and Lambda consumers, with final persistence to S3.

## Event Flow Diagram

```mermaid
graph TB
    subgraph "Event Producers"
        OS[Order Service Lambda]
        PS[Payment Service Lambda]
        IS[Inventory Service Lambda]
        MA[Migration Adapter<br/>Legacy REST → Events]
    end

    subgraph "Schema Validation"
        SV[Schema Validator<br/>JSON Schema per event type]
    end

    subgraph "EventBridge Layer"
        EB[Custom Event Bus<br/>ecommerce-analytics]
        SR[Schema Registry<br/>Event discovery & code gen]
        AR[Event Archive<br/>30-day retention / replay]
        
        subgraph "Routing Rules"
            R1[Rule: order.placed<br/>→ Orders Queue]
            R2[Rule: payment.processed<br/>→ Payments Queue]
            R3[Rule: order.shipped<br/>→ Shipments Queue]
            R4[Rule: inventory.updated<br/>→ Inventory Queue]
            R5[Rule: order.placed<br/>→ Kinesis Stream]
        end
    end

    subgraph "SQS Queue Layer"
        direction LR
        SQ1[Orders Queue<br/>60s visibility timeout<br/>14-day retention]
        SQ2[Payments Queue<br/>60s visibility timeout<br/>14-day retention]
        SQ3[Shipments Queue<br/>60s visibility timeout<br/>14-day retention]
        SQ4[Inventory Queue<br/>60s visibility timeout<br/>14-day retention]
    end

    subgraph "Dead Letter Queues"
        DLQ1[Orders DLQ<br/>maxReceiveCount: 3]
        DLQ2[Payments DLQ<br/>maxReceiveCount: 3]
        DLQ3[Shipments DLQ<br/>maxReceiveCount: 3]
        DLQ4[Inventory DLQ<br/>maxReceiveCount: 3]
    end

    subgraph "Lambda Consumers"
        LC1[Order Consumer<br/>batch: 10, window: 30s<br/>concurrency: 10]
        LC2[Payment Consumer<br/>batch: 10, window: 30s<br/>concurrency: 10]
        LC3[Shipment Consumer<br/>batch: 10, window: 30s<br/>concurrency: 10]
        LC4[Inventory Consumer<br/>batch: 10, window: 30s<br/>concurrency: 10]
    end

    subgraph "Observability"
        CW[CloudWatch Metrics<br/>messages_processed<br/>messages_failed<br/>processing_duration]
        SL[Structured JSON Logs<br/>timestamp, level, request_id<br/>event_type, order_id, duration_ms]
        AL[CloudWatch Alarms<br/>DLQ message count > 0]
    end

    subgraph "Persistence"
        S3R[S3 Raw Events Bucket<br/>Versioning enabled<br/>SSE-S3 encryption]
        SF[Step Functions<br/>Order Processing Workflow]
    end

    subgraph "DLQ Recovery"
        RP[DLQ Reprocessor Lambda]
        SNS[SNS Alert<br/>Queue name + count + sample ID]
    end

    %% Producer flow
    OS & PS & IS & MA --> SV
    SV -->|Valid| EB
    SV -->|Invalid| ERR[Structured Error<br/>Logged, not published]

    %% EventBridge routing
    EB --> SR
    EB --> AR
    EB --> R1 & R2 & R3 & R4 & R5

    %% Rules to queues
    R1 --> SQ1
    R2 --> SQ2
    R3 --> SQ3
    R4 --> SQ4

    %% Queue to consumer
    SQ1 --> LC1
    SQ2 --> LC2
    SQ3 --> LC3
    SQ4 --> LC4

    %% DLQ routing
    SQ1 -.->|3 failures| DLQ1
    SQ2 -.->|3 failures| DLQ2
    SQ3 -.->|3 failures| DLQ3
    SQ4 -.->|3 failures| DLQ4

    %% Consumer outputs
    LC1 --> S3R
    LC1 --> SF
    LC2 & LC3 & LC4 --> S3R

    %% Observability
    LC1 & LC2 & LC3 & LC4 --> CW
    LC1 & LC2 & LC3 & LC4 --> SL

    %% DLQ recovery
    DLQ1 & DLQ2 & DLQ3 & DLQ4 --> AL --> SNS
    RP -->|Republish| SQ1 & SQ2 & SQ3 & SQ4
```

## Event Envelope Format

All events published to EventBridge follow this envelope structure:

```json
{
  "source": "ecommerce.orders",
  "detail-type": "order.placed",
  "detail": {
    "order_id": "ORD-A1B2C3D4",
    "customer_id": "CUS-X9Y8Z7W6",
    "customer_tier": "gold",
    "items": [...],
    "total_value": 249.99,
    "currency": "GBP",
    "timestamp": "2024-01-15T14:30:00Z",
    "source_region": "eu-west-2"
  },
  "time": "2024-01-15T14:30:00Z",
  "resources": []
}
```

## Key Design Points

| Aspect | Decision | Rationale |
|--------|----------|-----------|
| Pre-publish validation | JSON Schema per event type | Prevents invalid events entering the system |
| Queue per event type | Separate SQS queues | Independent scaling, isolated failure domains |
| DLQ strategy | maxReceiveCount: 3 | Balance between retry opportunity and fast failure detection |
| Consumer batching | Batch 10, window 30s | Optimise Lambda invocations while maintaining latency |
| Partial batch failure | ReportBatchItemFailures | Individual message retry without reprocessing successes |
| Concurrency limit | 10 per consumer | Prevent downstream overload (DB, external APIs) |

## Failure Scenarios

1. **Schema validation failure** — Event rejected before publishing, structured error logged
2. **Consumer processing failure** — Message retried via SQS visibility timeout (up to 3 attempts)
3. **All retries exhausted** — Message moved to DLQ, CloudWatch alarm triggers SNS alert
4. **DLQ recovery** — Operator triggers reprocessor Lambda to republish to source queue
5. **EventBridge delivery failure** — Archive enables replay of missed events (30-day window)
