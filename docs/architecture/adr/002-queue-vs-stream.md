# ADR-002: Queue vs Stream — Hybrid Approach

## Status

Accepted

## Context

The platform needs to process events for two distinct purposes:

1. **Reliable delivery and processing** — Each event must be processed exactly once by a consumer Lambda, with retry capability and dead-letter handling for failures.
2. **Real-time aggregation** — Events must be aggregated over time windows (1-minute, 5-minute) for real-time dashboard metrics.

These two requirements have fundamentally different characteristics:

| Requirement | Reliable Processing | Real-Time Aggregation |
|-------------|--------------------|-----------------------|
| Delivery guarantee | Exactly-once (via SQS FIFO or at-least-once + idempotency) | At-least-once (idempotent writes) |
| Message lifecycle | Consumed and deleted | Retained for window duration |
| Consumer model | Competing consumers (one processes each message) | Fan-out (multiple consumers read same records) |
| Failure handling | DLQ with retry | Skip poisoned records, continue |
| Ordering | Not required (Standard queues) | Ordering within shard (by partition key) |
| Latency target | Seconds (acceptable) | Sub-second to seconds |

The two primary AWS options are:

1. **Amazon SQS** — Pull-based message queue with visibility timeout, DLQ support, and individual message deletion.
2. **Amazon Kinesis Data Streams** — Append-only log with ordered records, multiple consumers, and time-based retention.

## Decision

We will use a **hybrid approach**: SQS Standard queues for reliable event processing delivery, and Kinesis Data Streams for real-time aggregation.

EventBridge routes events to both targets simultaneously:
- Each event type gets a dedicated SQS queue for consumer processing
- Order events are additionally routed to a Kinesis stream for real-time metrics

## Consequences

### Positive

- **Right tool for each job:** SQS excels at reliable, decoupled delivery with DLQ support. Kinesis excels at ordered, replayable streaming with windowed aggregations.
- **Independent scaling:** SQS queues scale consumer concurrency independently per event type. Kinesis shards scale throughput for the streaming path separately.
- **Fault isolation:** A failure in the streaming aggregation path (Kinesis consumer) does not affect the reliable processing path (SQS consumers), and vice versa.
- **DLQ support:** SQS natively supports dead-letter queues with configurable maxReceiveCount. Kinesis has no DLQ concept — failed records require custom handling (bisect on error, skip).
- **Replay capability:** Kinesis retains records for 24 hours, enabling reprocessing after bug fixes. SQS messages are deleted after successful processing.
- **Cost-efficient at low volume:** SQS charges per-request ($0.40 per million). At demo scale (100s of events), cost is effectively zero. Kinesis on-demand charges $0.015/hour per shard minimum.
- **Demonstrates architectural breadth:** Using both patterns in a single platform shows understanding of when to choose each — a key SA interview differentiator.

### Negative

- **Increased complexity:** Two delivery mechanisms mean two sets of error handling, monitoring, and operational procedures.
- **Duplicate event delivery:** The same event is delivered to both SQS and Kinesis, increasing storage and processing cost. At demo scale, this is negligible.
- **Kinesis minimum cost:** On-demand Kinesis has a minimum cost even with zero traffic (~$0.015/hour per shard). Mitigated by on-demand demo deployment with immediate teardown.
- **Eventual consistency between paths:** The SQS consumer may process an event before or after the Kinesis aggregator sees it. For our analytics use case, this is acceptable.

### Cost Analysis by Throughput

| Scale | SQS Cost/month | Kinesis Cost/month | Total | Notes |
|-------|---------------|-------------------|-------|-------|
| 100 events/day | ~$0.00 | ~$10.80 (on-demand) | ~$10.80 | Kinesis dominates at low volume |
| 10,000 events/day | ~$0.12 | ~$10.80 | ~$10.92 | Still Kinesis-dominated |
| 1,000,000 events/day | ~$12.00 | ~$16.20 | ~$28.20 | Both contribute meaningfully |

*Note: Demo deployment runs for 2 hours maximum, so monthly costs do not apply. Actual demo cost: < £0.10 for both services combined.*

### When to Choose SQS vs Kinesis

| Choose SQS When... | Choose Kinesis When... |
|--------------------|----------------------|
| Each message processed by one consumer | Multiple consumers need the same data |
| Individual message retry is needed | Ordered processing within a partition |
| Dead-letter queue required | Time-window aggregations |
| Message-level visibility control | Replay/reprocessing from a point in time |
| Variable per-message processing time | High-throughput ingestion (1MB/s per shard) |
| Cost-sensitive at low volume | Sub-second latency requirement |
