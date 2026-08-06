# ADR-003: Step Functions Workflow Type

## Status

Accepted

## Context

The platform requires workflow orchestration for two use cases:

1. **Order Processing Workflow** — Multi-step business process with validation, routing based on order value (£500 threshold), human approval gate for high-value orders, parallel inventory reservation + payment capture, per-item enrichment, and fulfilment notification.
2. **Daily Analytics Pipeline** — Sequential batch process: trigger Glue crawlers, wait for completion, execute Athena queries, store results, send summary.

AWS Step Functions offers two workflow types:

1. **Standard Workflows** — Durable execution with full audit trail, exactly-once semantics, up to 1-year execution duration, and $0.025 per 1,000 state transitions.
2. **Express Workflows** — High-volume, short-duration (max 5 minutes), at-least-once semantics, $1.00 per million executions + duration charges.

## Decision

We will use **Step Functions Standard Workflows** for both the order processing workflow and the daily analytics pipeline.

## Consequences

### Positive

- **Execution audit trail:** Standard Workflows retain full execution history (input, output, timing for each state) accessible via the AWS Console and API. This is critical for:
  - Debugging order processing failures during demonstrations
  - Showing interviewers the execution flow visually
  - Compliance audit of order approvals
- **Human approval gate support:** The order processing workflow uses `waitForTaskToken` for the human approval state. Standard Workflows support long-running waits (up to 1 year). Express Workflows have a 5-minute maximum duration, making approval gates impossible.
- **Exactly-once execution:** Standard Workflows guarantee each state executes exactly once. For payment capture and inventory reservation, this prevents duplicate charges or double-reservations without requiring application-level idempotency.
- **Long-running support:** The daily analytics pipeline may take several minutes (Glue crawlers can run for 2-5 minutes). Standard Workflows support up to 1-year duration. Our 5-minute timeout for order processing is well within Standard limits.
- **Visual debugging:** The Step Functions Console shows a real-time visual execution graph for Standard Workflows — an excellent demonstration tool during interviews.
- **Error inspection:** Failed executions retain full state context (which state failed, error message, input that caused failure), enabling rapid debugging.

### Negative

- **Higher cost at scale:** Standard Workflows charge $0.025 per 1,000 state transitions. With ~8 states per order workflow execution, this is $0.0002 per order. At demo scale (10s of orders), cost is negligible.
- **Lower throughput:** Standard Workflows support 2,000 state transitions per second per account (vs millions for Express). This is sufficient for our e-commerce analytics scale.
- **No synchronous execution:** Standard Workflows only support asynchronous execution (StartExecution → poll/callback for result). Express supports synchronous invocation. For our use case, asynchronous with EventBridge completion events is the correct pattern.
- **State transition charges accumulate:** The parallel state (2 branches) and map state (up to 5 concurrent items) increase state transitions per execution. At ~20 transitions per order (worst case with retries), cost is $0.0005 per order.

### Decision Matrix

| Criterion | Standard | Express | Our Requirement |
|-----------|----------|---------|-----------------|
| Max duration | 1 year | 5 minutes | Hours (approval) ✓ Standard |
| Execution semantics | Exactly-once | At-least-once | Exactly-once preferred ✓ Standard |
| Audit trail | Full history | CloudWatch only | Full required ✓ Standard |
| waitForTaskToken | Supported | Not supported | Required ✓ Standard |
| Visual debugging | Console graph | Logs only | Needed for demo ✓ Standard |
| Cost (100 executions) | $0.02 | ~$0.0001 | Negligible difference |
| Throughput | 2,000 TPS | Millions TPS | Low volume ✓ Either |
| Synchronous invoke | No | Yes | Not needed ✓ Either |

### Alternative Considered: Hybrid (Standard + Express)

We considered using Standard for order processing (needs approval gate) and Express for the daily analytics pipeline (short-running, no approval). However:
- The analytics pipeline may exceed 5 minutes (Glue crawler time is variable)
- Maintaining two workflow types adds operational complexity
- At demo scale, the cost difference is zero
- Consistency in tooling simplifies the demonstration narrative

### Risk Mitigation

- The 5-minute workflow timeout on order processing catches stuck executions
- CloudWatch alarms on execution failures provide early warning
- The 2,000 TPS limit is monitored but not expected to be approached during demos
