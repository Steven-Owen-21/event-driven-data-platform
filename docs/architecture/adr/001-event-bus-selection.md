# ADR-001: Event Bus Selection

## Status

Accepted

## Context

The platform requires a central event routing mechanism to decouple event producers from consumers. Events must be routed based on their type (order.placed, payment.processed, order.shipped, inventory.updated) to specific downstream targets (SQS queues, Kinesis streams).

The two primary AWS options for event routing are:

1. **Amazon EventBridge** — A serverless event bus with content-based filtering, schema registry, and event archiving.
2. **Amazon SNS** — A pub/sub messaging service with topic-based filtering and fan-out to SQS, Lambda, HTTP, etc.

Both services can route events to SQS queues, but they differ significantly in filtering capability, schema governance, and operational features.

## Decision

We will use **Amazon EventBridge with a custom event bus** as the central event routing mechanism.

## Consequences

### Positive

- **Content-based filtering:** EventBridge rules can filter on any field within the event detail (e.g., `detail-type`, `detail.customer_tier`, `detail.total_value`). SNS only supports attribute-based filtering on message attributes, not payload content.
- **Schema Registry:** EventBridge provides a native Schema Registry for event discovery and code generation. With SNS, schema governance must be managed externally.
- **Event Archive and Replay:** EventBridge supports archiving events with configurable retention (30 days in our case) and replaying them to any target. SNS has no native replay capability.
- **Input transformation:** EventBridge rules can transform events before delivering to targets, reducing the need for intermediary Lambda functions.
- **Audit trail:** EventBridge integrates with CloudTrail for full event publishing audit. SNS provides delivery status logging but less granular event-level auditing.
- **Multiple targets per rule:** A single EventBridge rule can route to multiple targets (SQS + Kinesis), simplifying the fan-out pattern we need for simultaneous batch and streaming paths.

### Negative

- **Latency:** EventBridge has slightly higher publish latency compared to SNS (typically ~50-100ms vs ~20-30ms for SNS). This is acceptable for our analytics use case where sub-second latency is not required.
- **Throughput limits:** EventBridge has lower default quotas (10,000 PutEvents/second per account) compared to SNS. For our portfolio demonstration scale, this is not a concern.
- **Cost:** EventBridge charges $1.00 per million events published, while SNS charges $0.50 per million publishes. The difference is marginal at our scale and offset by avoiding additional Lambda transformations.
- **Complexity:** EventBridge rules use a more complex matching syntax than SNS subscription filters. This is a one-time learning cost that pays dividends in flexibility.

### Comparison Summary

| Criterion | EventBridge | SNS |
|-----------|-------------|-----|
| Content-based filtering | Full JSON path filtering | Attribute-only filtering |
| Schema governance | Native Schema Registry | External management |
| Event replay | Native archive (30-day) | Not supported |
| Fan-out to mixed targets | Single rule → multiple targets | Topic → subscriptions |
| Input transformation | Built-in | Requires Lambda |
| Latency | ~50-100ms | ~20-30ms |
| Cost (per 1M events) | $1.00 | $0.50 |
| SA interview relevance | High (modern pattern) | Moderate (established) |

### Risk Mitigation

- EventBridge throughput limits are monitored via CloudWatch and can be increased via service quota request if the demo receives unexpected traffic.
- The 30-day archive provides a safety net for debugging event flow issues during demonstrations.
