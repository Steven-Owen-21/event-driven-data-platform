# Architecture Comparison: Step Functions Standard vs Express Workflows

## Decision Context

The platform uses Step Functions for two workflows: order-processing-workflow (complex business logic with human approval) and daily-analytics-pipeline (scheduled data processing). This document analyses when to use Standard versus Express workflow types.

---

## Capability Comparison

| Capability | Standard Workflow | Express Workflow |
|------------|-------------------|-----------------|
| **Maximum duration** | 1 year | 5 minutes |
| **Execution semantics** | Exactly-once | At-least-once (Synchronous) or at-most-once (Async) |
| **Execution history** | Full audit trail in console (up to 25,000 events) | CloudWatch Logs only |
| **Start rate** | 2,000/sec per account (soft limit) | 100,000/sec per account |
| **State transition rate** | 4,000/sec per account | Nearly unlimited |
| **Pricing model** | Per state transition (£0.000025 each) | Per execution duration + memory |
| **Callback pattern** | waitForTaskToken supported | Not supported |
| **Nested workflows** | Can call Standard or Express | Can call Express only |
| **Activities** | Supported (external worker polling) | Not supported |
| **Map state** | Standard or Express child executions | Express child executions only |
| **Error handling** | Retry + Catch + ResultPath | Retry + Catch + ResultPath |
| **Execution visibility** | Step-by-step in console | Requires CloudWatch Logs analysis |
| **Idempotency** | Built-in (execution name deduplication) | No built-in deduplication |

---

## Cost Analysis: eu-west-2 (London) Pricing

### Standard Workflow

| Component | Price |
|-----------|-------|
| State transitions | £0.000025 per transition |
| Free tier | 4,000 transitions/month |

### Express Workflow

| Component | Price |
|-----------|-------|
| Duration (per 100ms) | £0.00001667 (64 MB memory) |
| Requests | £0.000001 per request |
| Duration scales with memory | Up to £0.0001334 (per 100ms at 512 MB) |

---

## Cost at Scale Points

### Scenario: Order Processing Workflow (12 state transitions per execution)

| Volume (executions/day) | Standard Cost/Month | Express Cost/Month | Notes |
|-------------------------|--------------------:|-------------------:|-------|
| 10 | £0.09 | £0.01 | Standard: 3,600 transitions. Express: ~30s × 10 × 30 days |
| 100 | £0.90 | £0.05 | Both negligible at this scale |
| 1,000 | £9.00 | £0.50 | Express 18× cheaper |
| 10,000 | £90.00 | £5.00 | Express 18× cheaper |
| 100,000 | £900.00 | £50.00 | Express significantly cheaper at volume |

**Note:** Express costs assume average execution duration of 30 seconds at 128 MB memory.

---

### Scenario: Daily Analytics Pipeline (8 state transitions, ~3 min execution)

| Executions/Month | Standard Cost | Express Cost | Notes |
|-----------------|-------------:|-------------:|-------|
| 30 (daily) | £0.006 | £0.03 | Standard cheaper for long, low-frequency workflows |
| 60 (twice daily) | £0.012 | £0.06 | Duration-based pricing penalises longer workflows |

**Note:** Express costs assume average execution duration of 3 minutes at 256 MB memory.

---

## Cost Summary

| Workflow Characteristic | Standard Wins | Express Wins |
|------------------------|---------------|--------------|
| Many transitions, short duration | ✗ | ✓ |
| Few transitions, long duration | ✓ | ✗ |
| Low volume (< 1K/day) | Marginal | Marginal |
| High volume (> 10K/day) | ✗ | ✓ |
| Includes wait states (hours/days) | ✓ (no cost while waiting) | ✗ (5-min max) |

---

## When to Choose Standard Workflows

Use Standard Workflows when you need:

1. **Exactly-once execution** — Business-critical workflows where duplicate processing causes financial impact (payment capture, inventory reservation)
2. **Long-running processes** — Workflows that wait for external events, human approval, or span hours/days
3. **Audit trail** — Full execution history visible in the Step Functions console for compliance and debugging
4. **Callback patterns** — `waitForTaskToken` for human-in-the-loop approval or external system callbacks
5. **Activities** — External workers polling for tasks (legacy system integration)
6. **Execution deduplication** — Prevent duplicate workflow starts using execution name

**Platform usage:** The order-processing-workflow uses Standard because it requires:
- `waitForTaskToken` for human approval on high-value orders (>£500)
- Full execution audit trail for order lifecycle visibility
- Exactly-once semantics for payment capture and inventory reservation
- Potential for wait states exceeding 5 minutes (approval timeouts)

---

## When to Choose Express Workflows

Use Express Workflows when you need:

1. **High throughput** — Processing >2,000 events/sec (e.g., IoT data transformation, real-time validation)
2. **Short-duration processing** — Workflows completing in seconds, not minutes
3. **Cost efficiency at volume** — Duration-based pricing is cheaper than per-transition at high volumes
4. **Streaming event processing** — Transform-validate-route patterns on individual events
5. **Synchronous request-response** — API Gateway → Express Workflow → response pattern
6. **Idempotent operations** — Where at-least-once delivery is acceptable (consumer handles duplicates)

**Platform consideration:** The daily-analytics-pipeline could use Express (under 5 min) but Standard was chosen because:
- Execution frequency is low (once daily) — cost difference is negligible
- Audit trail in console is valuable for demonstrating Step Functions knowledge
- May need to extend with wait states (crawler completion polling) in future

---

## Decision Matrix

| Requirement | Choose | Reasoning |
|-------------|--------|-----------|
| Human approval gate | Standard | waitForTaskToken not available in Express |
| Payment/inventory operations | Standard | Exactly-once prevents double-charging |
| Full execution visibility | Standard | Console audit trail for debugging |
| High-volume event transformation | Express | 100K/sec start rate, cheaper per execution |
| API Gateway synchronous call | Express | Synchronous Express returns response |
| Cost-sensitive at >10K executions/day | Express | Duration pricing beats per-transition |
| Workflow duration >5 minutes | Standard | Express has 5-minute hard limit |
| External system callback | Standard | Activities and waitForTaskToken |
| Data pipeline orchestration (daily) | Either | Low frequency makes cost irrelevant |
| IoT event routing/enrichment | Express | High throughput, short duration |

---

## Architecture: Both Workflow Types in This Platform

```
┌──────────────────────────────────────────────────────────────────┐
│                    Step Functions: Standard                        │
│                    "order-processing-workflow"                     │
│                                                                    │
│  ┌──────────┐   ┌───────────┐   ┌──────────────────┐            │
│  │ Validate │──▶│ Check     │──▶│ Human Approval    │◄── waitFor │
│  │ Order    │   │ Value>£500│   │ (Task Token)      │    TaskToken│
│  └──────────┘   └───────────┘   └──────────────────┘            │
│                       │                     │                      │
│                       ▼ (≤£500)             ▼ (Approved)          │
│              ┌────────────────────────────────┐                   │
│              │      Parallel State             │                   │
│              │  ┌───────────┬──────────────┐  │                   │
│              │  │ Reserve   │ Capture      │  │ 30s timeout       │
│              │  │ Inventory │ Payment      │  │                   │
│              │  └───────────┴──────────────┘  │                   │
│              └────────────────────────────────┘                   │
│                           │                                        │
│              ┌────────────▼────────────┐                          │
│              │ Map: Process Line Items  │ maxConcurrency: 5       │
│              └─────────────────────────┘                          │
│                           │                                        │
│              ┌────────────▼────────────┐                          │
│              │ Send Fulfilment Notice   │                          │
│              └─────────────────────────┘                          │
│                                                                    │
│  Why Standard: waitForTaskToken, exactly-once, audit trail        │
└──────────────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────────────┐
│                    Step Functions: Standard                        │
│                    "daily-analytics-pipeline"                      │
│                                                                    │
│  ┌─────────────┐   ┌────────────┐   ┌──────────┐   ┌────────┐  │
│  │ Trigger     │──▶│ Wait for   │──▶│ Execute  │──▶│ Store  │  │
│  │ Crawlers    │   │ Completion │   │ Queries  │   │ & Notify│  │
│  └─────────────┘   └────────────┘   └──────────┘   └────────┘  │
│                                                                    │
│  Why Standard: audit trail, potential wait >5min, low frequency   │
└──────────────────────────────────────────────────────────────────┘
```

---

## Key Trade-offs for This Platform

| Factor | Standard (chosen) | Express (alternative) |
|--------|-------------------|----------------------|
| Human approval gate | ✓ Supported (waitForTaskToken) | ✗ Not available |
| Execution visibility | ✓ Full console audit trail | ✗ CloudWatch Logs only |
| Payment idempotency | ✓ Exactly-once | ✗ At-least-once (need custom dedup) |
| Cost at demo volume | ~£0.09/month (negligible) | ~£0.01/month (negligible) |
| Maximum duration | 5-min timeout configured (1 year available) | 5-min hard limit |
| Portfolio demonstration | ✓ Shows understanding of both types | ✗ Only shows Express |
| Throughput ceiling | 2K starts/sec (sufficient) | 100K starts/sec (overkill) |

**Verdict:** Standard Workflow is the correct choice for the order-processing-workflow because the human approval gate (`waitForTaskToken`) is architecturally essential and exactly-once semantics prevent financial errors. The cost difference is negligible at portfolio/demo volumes. The daily-analytics-pipeline also uses Standard for audit trail value and future extensibility.

---

## Hybrid Pattern: Standard + Express

For production systems processing >10K orders/day, a hybrid approach is optimal:

```
EventBridge
    │
    ├──▶ Express Workflow: "validate-enrich-route" (high throughput)
    │         │
    │         ├── Validate order
    │         ├── Enrich with customer data
    │         └── Route: high-value → Standard, low-value → direct processing
    │
    └──▶ Standard Workflow: "high-value-order-approval" (audit + approval)
              │
              ├── Human approval gate
              ├── Payment capture (exactly-once)
              └── Inventory reservation
```

This pattern uses Express for the high-volume, low-risk validation/enrichment and Standard only for the subset requiring approval and financial operations — optimising both cost and reliability.

---

## References

- **Order processing workflow:** `infrastructure/modules/step-functions/definitions/order_processing.asl.json`
- **Daily analytics pipeline:** `infrastructure/modules/step-functions/definitions/daily_analytics.asl.json`
- **Step Functions Terraform:** `infrastructure/modules/step-functions/main.tf`
- **Task Lambdas:** `src/orchestration/`
- **Well-Architected review:** `docs/well-architected/review.md`
