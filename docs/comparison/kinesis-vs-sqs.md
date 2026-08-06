# Architecture Comparison: Kinesis Data Streams vs SQS

## Decision Context

The platform uses both Kinesis Data Streams (real-time aggregations) and SQS (reliable event delivery to consumers). This document analyses when each service is appropriate, with cost analysis at different throughput scenarios.

---

## Capability Comparison

| Capability | Kinesis Data Streams | SQS Standard |
|------------|---------------------|--------------|
| **Message ordering** | Per-shard ordering guaranteed | Best-effort ordering (FIFO available) |
| **Delivery semantics** | At-least-once (per consumer) | At-least-once |
| **Multiple consumers** | Yes (each with own iterator) | No (message consumed once per queue) |
| **Replay capability** | Yes (retention up to 365 days) | No (message deleted after processing) |
| **Latency** | Sub-second (70–200 ms typical) | Sub-second (1–10 ms typical) |
| **Throughput model** | Shard-based (1 MB/s write, 2 MB/s read per shard) or on-demand | Virtually unlimited (auto-scales) |
| **Batching** | Up to 500 records or 5 MB per PutRecords call | Up to 10 messages per SendMessageBatch |
| **Message size** | Up to 1 MB | Up to 256 KB (extended: 2 GB via S3) |
| **Retention** | 24 hours (default) to 365 days | 60 seconds to 14 days |
| **Dead letter queue** | No native DLQ | Yes (native DLQ support) |
| **Backpressure handling** | Iterator age increases, consumer must keep up | Messages queue until visibility timeout |
| **Scaling model** | Manual shard split/merge (or on-demand) | Automatic, invisible |

---

## Cost Analysis: eu-west-2 (London) Pricing

### Kinesis Data Streams — On-Demand Mode

| Component | Price |
|-----------|-------|
| Stream hour (per shard, minimum 4 shards on-demand) | £0.030/shard-hour |
| Data ingestion | £0.030/GB |
| Data retrieval | £0.025/GB |
| Extended retention (>24h) | £0.017/shard-hour |
| Long-term retention (>7 days) | £0.008/GB stored |

### Kinesis Data Streams — Provisioned Mode

| Component | Price |
|-----------|-------|
| Shard hour | £0.012/shard-hour |
| PUT payload units (25KB units) | £0.012/million |

### SQS Standard

| Component | Price |
|-----------|-------|
| First 1 million requests/month | Free |
| Standard queue requests (after free tier) | £0.32/million requests |
| Data transfer (same region) | £0.00 |

---

## Cost at Scale Points

### Scenario: 100 Events/Day (Development)

| Service | Monthly Cost | Notes |
|---------|-------------|-------|
| **Kinesis On-Demand** | **£86.40** | 4 shards × 720 hours × £0.030 (minimum) |
| **SQS** | **£0.00** | ~9,000 requests/month (within free tier) |

**Winner: SQS** — Kinesis minimum cost makes it impractical for low-volume development.

---

### Scenario: 10,000 Events/Day (Staging)

| Service | Monthly Cost | Notes |
|---------|-------------|-------|
| **Kinesis On-Demand** | **£86.42** | Base shard cost dominates; data transfer negligible |
| **Kinesis Provisioned (1 shard)** | **£8.64** | 1 shard handles 86.4K records/day (1,000/sec) |
| **SQS** | **£0.00** | ~900,000 requests/month (within free tier) |

**Winner: SQS** — Unless sub-second ordering or replay is required.

---

### Scenario: 100,000 Events/Day (Growth)

| Service | Monthly Cost | Notes |
|---------|-------------|-------|
| **Kinesis On-Demand** | **£86.73** | 4 shards still sufficient, minor data costs |
| **Kinesis Provisioned (1 shard)** | **£8.78** | 1 shard handles 864K records/day |
| **SQS** | **£2.56** | ~9M requests/month (8M billable after free tier) |

**Winner: SQS for cost** — Kinesis only justified if ordered streaming or multi-consumer fan-out required.

---

### Scenario: 1,000,000 Events/Day (Production)

| Service | Monthly Cost | Notes |
|---------|-------------|-------|
| **Kinesis On-Demand** | **£88.05** | Data costs: 30 GB in + 30 GB out |
| **Kinesis Provisioned (2 shards)** | **£17.42** | 2 shards for headroom at peak |
| **SQS** | **£28.48** | ~90M requests/month |

**Winner: Context-dependent** — At 1M/day, Kinesis provisioned becomes price-competitive with SQS while providing ordering and replay.

---

## Cost Summary Table

| Volume | Kinesis On-Demand | Kinesis Provisioned | SQS Standard |
|--------|-------------------|--------------------:|-------------:|
| 100/day | £86.40 | £8.64 (1 shard) | £0.00 |
| 10K/day | £86.42 | £8.64 (1 shard) | £0.00 |
| 100K/day | £86.73 | £8.78 (1 shard) | £2.56 |
| 1M/day | £88.05 | £17.42 (2 shards) | £28.48 |
| 10M/day | £104.45 | £86.64 (10 shards) | £284.80 |

---

## When to Choose Kinesis

Use Kinesis Data Streams when you need:

1. **Ordered event processing** — Events must be processed in arrival order within a partition (e.g., order state machine transitions must not be reordered)
2. **Multiple consumers per stream** — Several independent applications need to read the same events (fan-out without duplication)
3. **Event replay** — Ability to reprocess historical events from a specific point in time (debugging, new consumer bootstrapping)
4. **Real-time aggregations** — Sub-second tumbling/sliding window computations where batching latency is unacceptable
5. **Time-series analytics** — Continuous metrics computation over event streams

**Platform usage:** Kinesis powers the real-time dashboard aggregations (1-min and 5-min windows), where order count and revenue metrics must update within seconds for a live demonstration.

---

## When to Choose SQS

Use SQS when you need:

1. **Simple point-to-point delivery** — One producer, one consumer per message type
2. **Built-in DLQ support** — Automatic dead-letter routing after N failed processing attempts
3. **Cost-effective at low volumes** — Free tier covers up to 1M requests/month
4. **Decoupled, independent scaling** — Each queue scales independently with no shard management
5. **No ordering requirement** — Events can be processed in any order
6. **Visibility timeout retry** — Automatic retry without custom logic

**Platform usage:** SQS delivers events from EventBridge to Lambda consumers (orders, payments, shipments, inventory) where per-message independent processing and DLQ fault tolerance are more important than ordering.

---

## Decision Matrix

| Requirement | Choose | Reasoning |
|-------------|--------|-----------|
| Process each event exactly once (eventually) | SQS + DLQ | Built-in retry and dead-lettering |
| Process events in order | Kinesis | Per-shard ordering guarantees |
| Multiple services read same events | Kinesis or EventBridge fan-out | Kinesis for streaming; EventBridge for event-driven |
| Sub-second latency required | Either (both are low latency) | Kinesis has slight edge at p99 |
| Need to replay past events | Kinesis | Retention up to 365 days with replay |
| Budget-constrained development | SQS | Free tier; no minimum cost |
| No ops overhead desired | SQS | Auto-scales, no shard management |
| Windowed aggregations | Kinesis | Natural fit for tumbling window patterns |
| Spike handling without provisioning | SQS | Invisible auto-scaling |

---

## Hybrid Architecture (This Platform's Approach)

This platform uses **both** services for their strengths:

```
EventBridge
    │
    ├──→ SQS Queues ──→ Lambda Consumers (reliable delivery + DLQ)
    │         │
    │         └──→ Write to S3 Raw Events
    │
    └──→ Kinesis Data Stream ──→ Lambda Aggregator (real-time analytics)
                                        │
                                        └──→ DynamoDB Metrics (1-min, 5-min windows)
```

**SQS path (primary):** Every event goes through SQS for reliable processing with retry and DLQ. This is the "system of record" path where data integrity matters most.

**Kinesis path (analytics):** Order events are additionally routed to Kinesis for real-time dashboard metrics. This is the "fast path" optimised for latency, accepting that a poisoned record may be skipped.

---

## Latency Characteristics

| Metric | Kinesis (On-Demand) | SQS Standard |
|--------|--------------------:|-------------:|
| End-to-end (publish → consume) p50 | 70–100 ms | 5–20 ms |
| End-to-end p99 | 200–500 ms | 50–100 ms |
| Batching window impact | +10s (configured) | +30s (configured) |
| Consumer processing start (after batch) | Immediate | Immediate |

Note: Lambda event source mapping batching windows (Kinesis: 10s, SQS: 30s) dominate end-to-end latency. For lower latency, reduce batch windows at the cost of more Lambda invocations and higher cost.

---

## Operational Complexity

| Aspect | Kinesis | SQS |
|--------|---------|-----|
| Shard management | Manual split/merge (provisioned) or auto (on-demand) | None |
| Error handling | Custom (skip, retry, checkpoint) | Built-in (DLQ, visibility timeout) |
| Monitoring | Iterator age, GetRecords latency, write throttling | Queue depth, age of oldest message |
| Consumer scaling | Parallelisation factor per shard | Concurrent Lambda executions |
| Cost predictability | Shard-hour base cost always applies | Pure per-request pricing |

---

## Recommendations for This Platform

| Environment | Recommendation |
|-------------|---------------|
| **Local development** | SQS only (skip Kinesis, unnecessary cost and complexity) |
| **CI/CD testing** | SQS only (LocalStack Kinesis emulation is less reliable) |
| **Demo deployment** | Both (demonstrate streaming architecture knowledge) |
| **Production (if deployed)** | Both (SQS for reliability, Kinesis for real-time dashboard) |
| **Cost-constrained startup** | SQS only until real-time requirement validated by users |

---

## References

- **Kinesis implementation:** `src/streaming/aggregator.py`
- **SQS consumers:** `src/consumers/`
- **Terraform Kinesis module:** `infrastructure/modules/kinesis/`
- **Terraform SQS module:** `infrastructure/modules/sqs/`
- **Cost analysis detail:** `docs/cost-analysis.md`
- **Property test (aggregation):** `tests/property/test_streaming_aggregation.py`
