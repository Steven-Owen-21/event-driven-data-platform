# Cost Analysis: Event-Driven Data Platform

Cost estimates at three scale points using AWS eu-west-2 (London) region pricing. All figures in GBP (£) based on published on-demand pricing as of 2024.

## Scale Points

| Metric | Development (Local) | Staging | Production |
|--------|-------------------|---------|------------|
| Events/day | 100 | 10,000 | 1,000,000 |
| Events/month | 3,000 | 300,000 | 30,000,000 |
| Avg event size | 1 KB | 1 KB | 1 KB |
| Data ingested/month | 3 MB | 300 MB | 30 GB |

---

## Cost Breakdown by Service

### EventBridge

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| Custom events published/month | 3,000 | 300,000 | 30,000,000 |
| Price per million events | — | — | £0.80 |
| Monthly cost | £0.00 | £0.24 | £24.00 |
| Archive storage (1 KB × 30 days) | £0.00 | £0.01 | £0.69 |
| **Subtotal** | **£0.00** | **£0.25** | **£24.69** |

Notes: First 5M events/month are not free on custom buses. Archive pricing at S3 Standard rates.

---

### SQS (4 queues + 4 DLQs)

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| Requests/month (send + receive + delete × 3) | 9,000 | 900,000 | 90,000,000 |
| Price per million requests | — | — | £0.32 |
| First 1M requests/month | Free | Free | Free |
| Monthly cost | £0.00 | £0.00 | £28.48 |
| **Subtotal** | **£0.00** | **£0.00** | **£28.48** |

Notes: Each event generates ~3 SQS API calls (SendMessage, ReceiveMessage, DeleteMessage). First 1M requests free tier.

---

### Lambda (4 consumers + orchestration + streaming + AI)

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| Invocations/month (batched) | 300 | 30,000 | 3,000,000 |
| Avg duration per invocation | 200ms | 200ms | 200ms |
| Memory allocated | 256 MB | 256 MB | 256 MB |
| GB-seconds/month | 0.015 | 1.5 | 150 |
| Compute cost (£0.0000133/GB-s) | £0.00 | £0.02 | £2.00 |
| Request cost (£0.16/million) | £0.00 | £0.00 | £0.48 |
| Free tier (400K GB-s, 1M requests) | Covered | Covered | Partial |
| **Subtotal** | **£0.00** | **£0.00** | **£2.48** |

Notes: Batch processing (10 messages/invocation) significantly reduces invocation count. Free tier covers most scenarios below 1M events/day.

---

### Step Functions (Standard Workflow)

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| Workflow executions/month | 100 | 10,000 | 100,000 |
| State transitions per execution | ~8 | ~8 | ~8 |
| Total transitions/month | 800 | 80,000 | 800,000 |
| Price per 1000 transitions | — | — | £0.020 |
| First 4000 transitions/month | Free | Free | Free |
| Monthly cost | £0.00 | £1.52 | £15.92 |
| **Subtotal** | **£0.00** | **£1.52** | **£15.92** |

Notes: Not every event triggers a workflow — estimate 1 workflow per order event. Daily analytics pipeline adds ~30 transitions/day.

---

### S3 (Data Lake)

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| Storage (accumulated, 3 months) | 0.27 MB | 27 MB | 2.7 GB |
| Parquet storage (70% compression) | 0.08 MB | 8 MB | 800 MB |
| PUT requests/month | 3,000 | 300,000 | 30,000,000 |
| Storage cost (£0.019/GB) | £0.00 | £0.00 | £0.05 |
| PUT cost (£0.004/1000) | £0.01 | £1.20 | £120.00 |
| GET cost (£0.0003/1000) | £0.00 | £0.01 | £0.90 |
| Intelligent-Tiering monitoring (£0.002/1000 objects) | £0.00 | £0.01 | £0.60 |
| **Subtotal** | **£0.01** | **£1.22** | **£121.55** |

Notes: S3 PUT costs dominate at high volume. Consider batching writes (aggregate then write once per minute) to reduce PUT costs at 1M/day to ~£4/month.

---

### Glue

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| Crawler runs/month (daily) | 30 | 30 | 30 |
| Crawler DPU-hours/run | 0.1 | 0.1 | 0.5 |
| Price per DPU-hour | — | — | £0.35 |
| Monthly cost | £1.05 | £1.05 | £5.25 |
| Data Catalog storage | Free (first 1M objects) | Free | Free |
| **Subtotal** | **£1.05** | **£1.05** | **£5.25** |

Notes: Glue crawlers have a 10-minute minimum billing. Consider partition projection (Athena) to eliminate crawler costs entirely at scale.

---

### Athena

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| Queries/month | 50 | 200 | 1,000 |
| Avg data scanned per query | 1 MB | 10 MB | 50 MB |
| Total data scanned/month | 50 MB | 2 GB | 50 GB |
| Price per TB scanned | — | — | £3.97 |
| Minimum charge per query | 10 MB | 10 MB | 10 MB |
| Monthly cost | £0.00 | £0.01 | £0.20 |
| **Subtotal** | **£0.00** | **£0.01** | **£0.20** |

Notes: Parquet columnar format and partitioning dramatically reduce data scanned. 100MB per-query scan limit provides cost guardrail.

---

### Kinesis Data Streams (On-Demand)

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| Data ingested/month | 3 MB | 300 MB | 30 GB |
| On-demand ingestion (£0.030/GB) | £0.00 | £0.01 | £0.90 |
| On-demand retrieval (£0.025/GB) | £0.00 | £0.01 | £0.75 |
| Stream hour cost (£0.030/shard-hour, min 4 shards) | £86.40 | £86.40 | £86.40 |
| **Subtotal** | **£86.40** | **£86.42** | **£88.05** |

Notes: Kinesis on-demand has a minimum cost regardless of throughput. For low volumes (≤10K/day), SQS is far more cost-effective. See `docs/comparison/kinesis-vs-sqs.md` for detailed analysis. At production scale, Kinesis cost is justified by sub-second latency requirements.

---

### DynamoDB (Real-Time Metrics)

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| Write request units/month | 4,320 | 43,200 | 432,000 |
| Read request units/month | 8,640 | 86,400 | 864,000 |
| On-demand write (£0.000001125/WRU) | £0.00 | £0.05 | £0.49 |
| On-demand read (£0.000000225/RRU) | £0.00 | £0.02 | £0.19 |
| Storage (TTL keeps < 1 GB) | £0.00 | £0.00 | £0.00 |
| **Subtotal** | **£0.00** | **£0.07** | **£0.68** |

Notes: TTL (24 hours) keeps table small. On-demand mode eliminates capacity planning.

---

### Bedrock (Claude - AI Query Service)

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| AI queries/month | 10 | 100 | 500 |
| Avg input tokens per query | 2,000 | 2,000 | 2,000 |
| Avg output tokens per query | 500 | 500 | 500 |
| Input cost (£0.0024/1K tokens) | £0.05 | £0.48 | £2.40 |
| Output cost (£0.012/1K tokens) | £0.06 | £0.60 | £3.00 |
| **Subtotal** | **£0.11** | **£1.08** | **£5.40** |

Notes: Costs based on Claude 3 Haiku pricing (most cost-effective for text-to-SQL). Query volume is user-driven, not event-driven.

---

### SNS (Notifications)

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| Notifications/month | 10 | 100 | 1,000 |
| Email delivery cost | Free (first 1000) | Free | £0.00 |
| **Subtotal** | **£0.00** | **£0.00** | **£0.00** |

---

### API Gateway (Migration Adapter + AI Query)

| Metric | 100/day | 10K/day | 1M/day |
|--------|---------|---------|--------|
| REST API calls/month | 3,010 | 100,100 | 500,500 |
| Price per million calls | — | — | £2.84 |
| First 333M calls/month tier | — | — | — |
| Monthly cost | £0.01 | £0.28 | £1.42 |
| **Subtotal** | **£0.01** | **£0.28** | **£1.42** |

---

## Monthly Cost Summary

| Service | 100/day (Dev) | 10K/day (Staging) | 1M/day (Production) |
|---------|---------------|-------------------|---------------------|
| EventBridge | £0.00 | £0.25 | £24.69 |
| SQS | £0.00 | £0.00 | £28.48 |
| Lambda | £0.00 | £0.00 | £2.48 |
| Step Functions | £0.00 | £1.52 | £15.92 |
| S3 | £0.01 | £1.22 | £121.55 |
| Glue | £1.05 | £1.05 | £5.25 |
| Athena | £0.00 | £0.01 | £0.20 |
| Kinesis | £86.40 | £86.42 | £88.05 |
| DynamoDB | £0.00 | £0.07 | £0.68 |
| Bedrock | £0.11 | £1.08 | £5.40 |
| SNS | £0.00 | £0.00 | £0.00 |
| API Gateway | £0.01 | £0.28 | £1.42 |
| **Total** | **£87.58** | **£91.90** | **£294.12** |

---

## Cost Without Kinesis (SQS-Only Architecture)

For scenarios where sub-second latency is not required:

| Service | 100/day (Dev) | 10K/day (Staging) | 1M/day (Production) |
|---------|---------------|-------------------|---------------------|
| **Total (SQS-only)** | **£1.18** | **£5.48** | **£206.07** |

Removing Kinesis saves £86–88/month across all tiers. The SQS-only architecture is recommended for development and staging environments.

---

## Demo Session Cost (2-Hour Deployment)

| Service | Estimated Cost |
|---------|---------------|
| Lambda (invocations during demo) | £0.00 |
| Step Functions (10 workflow demos) | £0.00 |
| S3 (minimal storage) | £0.00 |
| Kinesis (2 shard-hours minimum) | £0.24 |
| DynamoDB (on-demand, minimal) | £0.00 |
| Glue crawler (1 run) | £0.06 |
| Athena (5 queries, ~50 MB each) | £0.00 |
| Bedrock (5 AI queries) | £0.03 |
| EventBridge (100 events) | £0.00 |
| **Total demo session** | **< £0.50** |

Well within the £3 target budget for a single demo session (Requirement 11.6).

---

## Cost Optimisation Recommendations

### Immediate (Implemented)

1. **Zero-cost development**: LocalStack for all local testing
2. **On-demand pricing**: DynamoDB, Kinesis use on-demand mode
3. **S3 lifecycle policies**: Auto-archive raw data, delete query results
4. **Scan limits**: Athena 100MB per-query cap
5. **Intelligent-Tiering**: Auto-optimise processed data storage class

### At Scale (10K+ events/day)

1. **Batch S3 writes**: Aggregate events before PUT to reduce request costs (saves ~£119/month at 1M/day)
2. **Partition projection**: Replace Glue crawlers with Athena partition projection (saves ~£5/month)
3. **Reserved capacity**: Kinesis provisioned mode if sustained throughput is predictable
4. **Savings Plans**: Lambda compute savings plan for consistent workloads (up to 17% saving)
5. **S3 Express One Zone**: For query results bucket if high-frequency access pattern

### Architecture Decisions Impacting Cost

| Decision | Cost Impact | Trade-off |
|----------|-------------|-----------|
| Kinesis vs SQS-only | +£86/month minimum | Sub-second latency vs cost |
| Standard vs Express Step Functions | Standard: per-transition; Express: per-duration | Audit trail vs cost at volume |
| Glue crawlers vs partition projection | +£1–5/month | Auto-schema discovery vs manual schema |
| Bedrock Haiku vs Sonnet | Sonnet 10× more expensive | Quality vs cost for text-to-SQL |
