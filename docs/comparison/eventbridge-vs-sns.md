# Architecture Comparison: EventBridge vs SNS

## Decision Context

The platform requires a central event routing layer to distribute domain events (order.placed, payment.processed, order.shipped, inventory.updated) to multiple downstream consumers. This document analyses EventBridge and SNS as candidates, explaining why EventBridge was selected.

---

## Capability Comparison

| Capability | EventBridge | SNS |
|------------|-------------|-----|
| **Routing model** | Content-based filtering on any event field | Topic-based with basic filter policies |
| **Filter complexity** | Prefix, suffix, numeric range, exists, anything-but | Exact match, prefix, numeric range, exists |
| **Schema management** | Built-in Schema Registry with discovery and code generation | None (schemas managed externally) |
| **Event replay** | Archive with configurable retention (up to indefinite) | No native replay |
| **AWS service integrations** | 35+ sources natively (CloudTrail, S3, CodePipeline, etc.) | Manual setup or EventBridge required |
| **Targets per rule** | Up to 5 targets per rule (up to 300 rules per bus) | Up to 12.5M subscriptions per topic |
| **Message size** | Up to 256 KB | Up to 256 KB |
| **Delivery guarantee** | At-least-once | At-least-once |
| **Ordering** | No ordering guarantee | No ordering guarantee (FIFO topics available) |
| **Latency** | ~500 ms typical (higher than SNS) | ~20-50 ms typical |
| **Throughput** | Soft limit: 10,000 events/sec per region (requestable increase) | Nearly unlimited (high throughput) |
| **Dead letter queue** | Per-rule DLQ for failed delivery | Per-subscription DLQ |
| **Fan-out pattern** | Multiple rules matching same event | Topic → multiple subscriptions |
| **Cross-account** | Native cross-account event bus policies | Cross-account subscription |
| **Pricing model** | Per event published (£0.90/million custom events) | Per message published + per delivery |

---

## Cost Analysis: eu-west-2 (London) Pricing

### EventBridge Custom Events

| Component | Price |
|-----------|-------|
| Custom events published | £0.90 per million events |
| Schema Registry (discovery) | Free (included) |
| Archive storage | £0.023 per GB (standard S3 pricing) |
| Archive replay | £0.09 per million replayed events |
| Partner events | Free |

### SNS Standard Topics

| Component | Price |
|-----------|-------|
| First 1 million publishes/month | Free |
| Subsequent publishes | £0.40 per million |
| SQS deliveries | Free (same region) |
| Lambda deliveries | Free |
| HTTP/S deliveries | £0.50 per million |
| SMS deliveries | Variable by country |

---

## Cost at Scale Points

### Scenario: 100 Events/Day (~3,000/month)

| Service | Monthly Cost | Notes |
|---------|-------------|-------|
| **EventBridge** | **£0.003** | 3K events × £0.90/million |
| **SNS** | **£0.00** | Within free tier (1M publishes) |

**Winner: SNS** — Free tier makes it marginally cheaper at negligible volumes.

---

### Scenario: 10,000 Events/Day (~300,000/month)

| Service | Monthly Cost | Notes |
|---------|-------------|-------|
| **EventBridge** | **£0.27** | 300K events × £0.90/million |
| **SNS** | **£0.00** | Still within free tier |

**Winner: SNS on cost alone** — But EventBridge's filtering and replay features justify the minimal cost.

---

### Scenario: 1,000,000 Events/Day (~30 million/month)

| Service | Monthly Cost | Notes |
|---------|-------------|-------|
| **EventBridge** | **£27.00** | 30M events × £0.90/million |
| **SNS** | **£11.60** | 29M billable publishes × £0.40/million |

**Winner: SNS on raw cost** — EventBridge costs 2.3× more. Schema Registry and archive justify the premium for complex architectures.

---

## Cost Summary Table

| Volume (events/day) | EventBridge | SNS Standard |
|---------------------|-------------|-------------|
| 100 | £0.003 | £0.00 |
| 10,000 | £0.27 | £0.00 |
| 100,000 | £2.70 | £3.96 |
| 1,000,000 | £27.00 | £11.60 |
| 10,000,000 | £270.00 | £116.00 |

---

## When to Choose EventBridge

Use EventBridge when you need:

1. **Content-based routing** — Route events to different targets based on event payload fields without code changes (e.g., route `order.placed` with `customer_tier: "platinum"` to a priority queue)
2. **Schema governance** — Centralised schema registry with discovery, versioning, and code generation for producer/consumer contracts
3. **Event replay** — Archive events and replay them to reprocess historical data or bootstrap new consumers
4. **AWS service integration** — React to native AWS events (S3 object created, CodePipeline state change, EC2 state change) without custom glue code
5. **Multi-tenant event buses** — Isolate event routing per domain or team with separate event buses and cross-account policies
6. **Evolving routing rules** — Add new consumers by creating rules without modifying producers

**Platform usage:** EventBridge is the central event bus because the platform needs content-based routing (event detail-type), schema governance (JSON Schema definitions), event replay (30-day archive for debugging), and the ability to add new consumers without modifying existing code.

---

## When to Choose SNS

Use SNS when you need:

1. **Simple fan-out** — One topic, multiple subscribers, no content-based filtering needed
2. **Maximum throughput** — Near-unlimited publish rate without soft limits or quota requests
3. **Lowest latency** — Sub-50ms delivery when routing speed is critical
4. **Multi-protocol delivery** — SMS, email, HTTP/S endpoints alongside SQS/Lambda
5. **FIFO ordering** — SNS FIFO topics provide strict ordering (EventBridge has no ordering guarantee)
6. **Cost sensitivity at high volume** — 2.3× cheaper per event at million-per-day scale

**Platform usage:** SNS is used for operational notifications (DLQ alarms, pipeline alerts, cost safety alerts) where simple fan-out to email/SMS is needed without content-based routing.

---

## Decision Matrix

| Requirement | Choose | Reasoning |
|-------------|--------|-----------|
| Route by event content (payload fields) | EventBridge | Native content-based filtering rules |
| Simple topic → subscriber fan-out | SNS | Lower cost, lower latency, simpler |
| Schema versioning and discovery | EventBridge | Built-in Schema Registry |
| Replay historical events | EventBridge | Archive and replay capabilities |
| React to AWS service events | EventBridge | 35+ native sources |
| SMS/email notifications | SNS | Multi-protocol delivery |
| Strict message ordering | SNS (FIFO) | EventBridge has no ordering |
| Budget-constrained, high volume | SNS | ~2× cheaper at scale |
| New consumers without code changes | EventBridge | Rule-based routing, no producer changes |
| Cross-service orchestration trigger | EventBridge | Native Step Functions integration |

---

## Architecture: Complementary Usage in This Platform

```
                    ┌─────────────────────────────┐
                    │     EventBridge Custom Bus    │
                    │    "ecommerce-analytics"      │
                    │                               │
                    │  ┌─────────────────────────┐  │
                    │  │ Rules (content-based):   │  │
                    │  │  order.placed → SQS      │  │
                    │  │  payment.processed → SQS │  │
                    │  │  order.shipped → SQS     │  │
                    │  │  inventory.updated → SQS │  │
                    │  └─────────────────────────┘  │
                    │                               │
                    │  Schema Registry │ 30-day Archive│
                    └─────────────────────────────┘
                                  │
                    ┌─────────────┴───────────────┐
                    │                             │
            ┌───────▼───────┐           ┌────────▼──────┐
            │  SQS Queues   │           │  SNS Topics   │
            │  (processing) │           │  (alerting)   │
            └───────────────┘           └───────────────┘
                    │                             │
            ┌───────▼───────┐           ┌────────▼──────┐
            │ Lambda        │           │ Email/Ops     │
            │ Consumers     │           │ Notifications │
            └───────────────┘           └───────────────┘
```

**EventBridge** handles the core domain event routing where:
- Content-based filtering determines which queue receives each event
- Schema Registry enforces producer-consumer contracts
- Archive provides replay for debugging and new consumer bootstrapping

**SNS** handles operational alerting where:
- DLQ alarms notify operators via email
- Pipeline failure alerts reach the team
- Cost safety alerts (4-hour demo timeout) need immediate visibility

---

## Key Trade-offs for This Platform

| Factor | EventBridge (chosen for routing) | SNS (if chosen instead) |
|--------|--------------------------------|------------------------|
| Adding a new event type | Add a rule — no code change | Create topic + wire subscriptions |
| Debugging production issues | Replay archived events | Events are gone after delivery |
| Schema evolution | Registry tracks versions | Manual schema management |
| Latency (p99) | ~500ms (acceptable for analytics) | ~50ms (faster but not needed) |
| Throughput ceiling | 10K/sec soft limit (sufficient) | Virtually unlimited |
| Operational complexity | Single bus with rules | Multiple topics to manage |
| Per-event cost | Higher (£0.90/M) | Lower (£0.40/M) |

**Verdict:** EventBridge's content-based routing, schema governance, and event replay provide significant architectural value that outweighs the modest cost premium. The platform's throughput requirements (~100K events/day for demo) are well within EventBridge limits.

---

## References

- **EventBridge module:** `infrastructure/modules/eventbridge/main.tf`
- **Event schemas:** `src/schemas/`
- **Event publisher:** `src/producers/event_publisher.py`
- **SNS notifications:** `infrastructure/modules/sqs/main.tf` (DLQ alarms)
- **Well-Architected review:** `docs/well-architected/review.md`
