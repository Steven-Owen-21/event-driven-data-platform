# AWS Well-Architected Framework Review

## Platform: Event-Driven E-Commerce Analytics

This document reviews the event-driven data platform against all six pillars of the AWS Well-Architected Framework, with specific references to implementation decisions and trade-offs.

---

## 1. Operational Excellence

> *The ability to support development and run workloads effectively, gain insight into their operations, and to continuously improve supporting processes and procedures.*

### Infrastructure as Code

| Practice | Implementation | Reference |
|----------|---------------|-----------|
| All infrastructure defined in code | Terraform modules for every AWS service | `infrastructure/modules/` |
| Environment parity | Shared modules with `dev.tfvars` / `demo.tfvars` | `infrastructure/environments/` |
| Repeatable deployments | Single-command provisioning via Terraform | `scripts/deploy_local.py` |
| Drift detection | Terraform plan in CI pipeline | `.github/workflows/ci.yml` |

### CI/CD Automation

| Stage | Tools | What It Validates |
|-------|-------|-------------------|
| Lint | black, ruff, mypy | Code style, import ordering, type safety |
| Unit test | pytest | Specific behaviour verification |
| Property test | Hypothesis (200 examples in CI) | Universal correctness properties |
| Security scan | Checkov/tfsec | Terraform misconfigurations (fail on HIGH/CRITICAL) |
| Integration test | LocalStack + pytest | End-to-end event flows |
| Deploy | Terraform + GitHub OIDC | Demo environment provisioning |

**Reference:** `.github/workflows/ci.yml`, `.github/workflows/cd.yml`, `.github/workflows/demo.yml`

### Structured Logging and Observability

- All Lambda consumers emit structured JSON logs with fields: `timestamp`, `level`, `request_id`, `event_type`, `order_id`, `processing_duration_ms`
- Custom CloudWatch metrics emitted per event type: `messages_processed`, `messages_failed`, `processing_duration`
- CloudWatch alarms on DLQ message counts for immediate failure visibility
- Step Functions execution history provides built-in workflow observability

**Reference:** `src/consumers/structured_logger.py`, `src/consumers/metrics_emitter.py`

### Runbooks and Operational Procedures

- Documented procedures for: deployment, event generation, analytics queries, NL queries, teardown
- DLQ reprocessor Lambda for operational recovery
- Sample event generator for testing and demonstration
- Named Athena queries for common analytics use cases

**Reference:** `docs/runbook.md`, `src/dlq/reprocessor.py`, `scripts/generate_events.py`

### Improvement Mechanisms

- Property-based tests surface edge cases that unit tests miss
- EventBridge archive enables event replay for debugging production issues
- Modular Terraform structure allows incremental improvement per service
- ADRs document decision rationale for future review

---

## 2. Security

> *The ability to protect data, systems, and assets to take advantage of cloud technologies to improve your security.*

### Identity and Access Management

| Principle | Implementation |
|-----------|---------------|
| Least-privilege IAM | Each Lambda has a dedicated IAM role scoped to only required actions and resources |
| No long-lived credentials | GitHub OIDC federation for CI/CD deployments |
| Resource policies | SQS queue policies restrict publishing to EventBridge service principal and platform roles |
| EventBridge bus policy | Only authorised IAM roles can publish events |
| AI Query Service IAM | Scoped to Bedrock InvokeModel, Athena queries, Glue GetTable, S3 query results only |

**Reference:** `infrastructure/modules/lambda/main.tf`, `infrastructure/modules/bedrock-ai/main.tf`

### Data Protection

| Layer | Mechanism |
|-------|-----------|
| Encryption at rest | SSE-S3 enforced on all S3 buckets; bucket policies deny unencrypted uploads |
| Encryption in transit | All AWS API calls use TLS; no custom networking required for serverless |
| S3 bucket policies | Explicit deny for `s3:PutObject` without `x-amz-server-side-encryption` |
| DynamoDB encryption | AWS-owned keys (default) for real-time metrics table |
| Secrets management | LocalStack Secrets Manager for local development; no secrets in code |

**Reference:** `infrastructure/modules/s3-datalake/main.tf`

### Automated Security Scanning

- Checkov/tfsec runs against all Terraform code in CI pipeline
- Fails build on HIGH or CRITICAL findings
- Scans for: public S3 buckets, missing encryption, overly permissive IAM, unencrypted data stores

**Reference:** `.github/workflows/ci.yml` (security-scan stage)

### Network Security

- Serverless architecture minimises attack surface — no persistent servers, no open ports
- API Gateway provides rate limiting and request validation for public-facing endpoints
- VPC isolation available for production deployment (not required for demo)
- No internet-facing resources beyond API Gateway endpoints

### Security Improvement Opportunities

- Add AWS WAF to API Gateway for production deployments
- Implement VPC endpoints for S3 and DynamoDB to avoid public internet transit
- Add KMS customer-managed keys for sensitive data encryption
- Implement Cognito or IAM authorizers on API Gateway endpoints

---

## 3. Reliability

> *The ability of a workload to perform its intended function correctly and consistently when it's expected to.*

### Fault Isolation and Recovery

| Pattern | Implementation | Benefit |
|---------|---------------|---------|
| Dead Letter Queues | Each SQS queue has a paired DLQ (maxReceiveCount=3) | Failed messages preserved for investigation |
| Partial batch failures | Lambda consumers report per-message failures via `ReportBatchItemFailures` | Good messages aren't re-processed |
| DLQ reprocessor | Lambda reads from DLQ and republishes to source queue | Operational recovery without data loss |
| Poisoned record handling | Kinesis consumer logs and skips undeserializable records | Stream processing continues |

**Reference:** `infrastructure/modules/sqs/main.tf`, `src/consumers/base_consumer.py`, `src/streaming/aggregator.py`

### Retry Mechanisms

| Component | Strategy |
|-----------|----------|
| SQS consumers | Visibility timeout (60s) with 3 attempts before DLQ |
| Step Functions tasks | Exponential backoff: initial 1s, rate 2.0, max 3 attempts |
| AI Query Service | Failed SQL regenerated via Bedrock with error context, 1 retry |
| Workflow timeout | 5-minute maximum execution; transitions to error handler |
| Parallel state timeout | 30-second combined timeout for inventory + payment |

**Reference:** `infrastructure/modules/step-functions/definitions/order_processing.asl.json`

### Event Replay Capability

- EventBridge archive configured with 30-day retention
- Events can be replayed to reprocess historical data or bootstrap new consumers
- Kinesis stream retention (24h default) provides short-term replay for streaming consumers

**Reference:** `infrastructure/modules/eventbridge/main.tf`

### Error Handling and Observability

- Step Functions catch blocks route failures to dedicated error-handling state
- Error state publishes `workflow.failed` event to EventBridge for alerting
- CloudWatch alarms on DLQ message counts trigger SNS notifications
- Structured logging captures full error context for investigation

### Reliability Improvement Opportunities

- Multi-AZ deployment (already provided by managed services: SQS, Lambda, S3, Kinesis)
- Cross-region replication for S3 data lake (disaster recovery)
- Circuit breaker pattern on downstream service calls
- SQS FIFO queues for ordering guarantees where needed

---

## 4. Performance Efficiency

> *The ability to use computing resources efficiently to meet system requirements, and to maintain that efficiency as demand changes and technologies evolve.*

### Serverless Auto-Scaling

| Service | Scaling Model | Configuration |
|---------|--------------|---------------|
| Lambda consumers | Concurrent executions (max 10 per function) | Prevents downstream overload |
| SQS | Unlimited throughput (auto-scales) | No capacity planning required |
| Kinesis | On-demand mode (auto-scales shards) | No manual shard management |
| DynamoDB | On-demand capacity | Pay-per-request, auto-scales |
| Athena | Serverless query execution | No cluster provisioning |
| Glue crawlers | Serverless (runs only when scheduled) | Daily schedule, no idle compute |

**Reference:** `infrastructure/modules/lambda/main.tf`, `infrastructure/modules/kinesis/main.tf`

### Batch Processing Optimisation

| Optimisation | Implementation | Impact |
|--------------|---------------|--------|
| SQS batch size 10 | Process up to 10 messages per Lambda invocation | Reduced invocation overhead |
| SQS batching window 30s | Accumulate messages before triggering | Fewer cold starts at low volume |
| Kinesis batch size 100 | Process up to 100 records per invocation | Efficient stream processing |
| Kinesis batching window 10s | Balance latency vs efficiency | Sub-30s real-time aggregations |
| Kinesis parallelisation factor 2 | 2 concurrent batches per shard | Higher throughput per shard |

### Columnar Data Format

- Apache Parquet format for processed data lake
- Columnar storage enables Athena to read only required columns (predicate pushdown)
- Compressed storage reduces S3 costs and query scan volumes
- Schema evolution support allows adding fields without rewriting historical data

**Reference:** `src/transformation/parquet_writer.py`

### Query Optimisation (Partition Pruning)

- Data partitioned by `year/month/day/event_type`
- Athena automatically prunes partitions based on WHERE clauses
- 100MB per-query scan limit prevents runaway costs
- Glue Data Catalog maintains partition metadata for efficient query planning

**Example:** A query for "yesterday's orders" scans only one day's partition (~1/365th of total data).

**Reference:** `src/transformation/partition.py`, `infrastructure/modules/glue-athena/main.tf`

### Performance Improvement Opportunities

- Lambda SnapStart (when available for Python) for reduced cold start latency
- Provisioned concurrency for latency-sensitive consumers
- Athena result caching for repeated queries
- S3 Select for pre-filtering within objects

---

## 5. Cost Optimisation

> *The ability to run systems to deliver business value at the lowest price point.*

### Zero-Cost Development Model

| Component | Cost Strategy |
|-----------|---------------|
| Local development | LocalStack emulates all AWS services at zero cost |
| CI/CD pipeline | GitHub Actions free for public repos (unlimited minutes) |
| Integration testing | LocalStack in CI pipeline — no AWS costs |
| Demo deployment | On-demand provisioning with immediate teardown |
| Cost safety net | 4-hour alert if demo not torn down |

**Reference:** `docker-compose.yml`, `.github/workflows/demo.yml`

### On-Demand and Pay-Per-Use Pricing

| Service | Pricing Model | Idle Cost |
|---------|--------------|-----------|
| Lambda | Per-invocation + per-ms duration | £0.00 |
| SQS | Per-request (free tier: 1M/month) | £0.00 |
| EventBridge | Per-event published | £0.00 |
| Athena | Per-TB scanned | £0.00 |
| Kinesis (on-demand) | Per-shard-hour + per-GB | Minimum shard cost |
| DynamoDB (on-demand) | Per read/write request unit | £0.00 |
| Step Functions | Per-state-transition | £0.00 |
| S3 | Per-GB stored + per-request | Storage only |
| Glue crawlers | Per-DPU-hour (only when running) | £0.00 |

### S3 Lifecycle Policies

| Bucket | Policy | Cost Impact |
|--------|--------|-------------|
| Raw events | Transition to Glacier Deep Archive after 90 days | ~95% storage cost reduction |
| Processed data | Intelligent-Tiering (auto-optimises) | Automatic cost reduction for infrequent access |
| Query results | Delete after 7 days | No long-term storage cost |
| DynamoDB metrics | TTL deletes after 24 hours | Bounded table size |

**Reference:** `infrastructure/modules/s3-datalake/main.tf`

### Query Cost Controls

- Athena workgroup enforces 100MB per-query scan limit
- AI Query Service rejects queries exceeding scan limit before execution
- Partition pruning reduces scanned data by orders of magnitude
- Parquet columnar format means only queried columns are scanned

### Demo Deployment Cost

- Target: under £3 for a 2-hour demo session
- All services on demand — cost accrues only during demo
- `terraform destroy` returns to £0 immediately
- SNS alert at 4 hours provides cost safety net

**Reference:** `docs/cost-analysis.md`

### Cost Improvement Opportunities

- Reserved capacity for Kinesis if streaming becomes permanent
- S3 batch operations for bulk lifecycle transitions
- Lambda Power Tuning for right-sizing memory allocations
- Savings Plans for sustained Lambda usage in production

---

## 6. Sustainability

> *The ability to continually improve sustainability impacts by reducing energy consumption and increasing efficiency.*

### Serverless-First Architecture

- **No idle compute:** Lambda functions execute only when events arrive; zero resource consumption between events
- **No over-provisioned servers:** No EC2 instances, no containers running idle, no capacity planning waste
- **Shared infrastructure:** AWS manages the underlying fleet across all customers, maximising utilisation
- **Auto-scaling efficiency:** Resources scale precisely with demand — no headroom provisioning

### Efficient Data Formats

| Format | Efficiency Benefit |
|--------|-------------------|
| Apache Parquet | Columnar compression reduces storage 60-80% vs JSON |
| Parquet + partition pruning | Queries read only relevant data, reducing I/O |
| Batch processing | Multiple records per Lambda invocation reduces overhead |
| DynamoDB TTL | Automatic deletion prevents unbounded data growth |

### Lifecycle Management

| Mechanism | Sustainability Impact |
|-----------|----------------------|
| S3 lifecycle → Glacier | Moves cold data to low-energy storage tier |
| Query results deletion (7 days) | Prevents accumulation of ephemeral data |
| DynamoDB TTL (24 hours) | Bounded table size, no growing storage footprint |
| Event archive (30 days) | Finite retention prevents unbounded growth |
| On-demand Kinesis | Shards scale down when traffic reduces |

### Development Practices

- LocalStack eliminates AWS resource usage during development and testing
- CI pipeline runs against local emulation — no cloud resources consumed for testing
- On-demand demo deployment means zero cloud resource consumption 99% of the time
- Public GitHub repo uses shared GitHub Actions runners (no dedicated CI infrastructure)

### Sustainability Improvement Opportunities

- Graviton (ARM) Lambda functions for ~20% better energy efficiency
- S3 Intelligent-Tiering automatic archival for processed data
- Athena query result caching to avoid re-scanning data
- Regional selection based on carbon intensity (AWS renewable energy data)

---

## Summary: Pillar Scorecard

| Pillar | Maturity | Key Strength | Primary Gap |
|--------|----------|-------------|-------------|
| Operational Excellence | ★★★★☆ | Full IaC, CI/CD, structured logging, property tests | No runbook automation (manual procedures) |
| Security | ★★★★☆ | Least-privilege IAM, encryption at rest, OIDC federation | No WAF, no VPC endpoints, no Cognito auth |
| Reliability | ★★★★★ | DLQs, retries, partial batch failures, event replay | No cross-region DR (acceptable for portfolio) |
| Performance Efficiency | ★★★★☆ | Serverless auto-scaling, Parquet, partition pruning | No provisioned concurrency, no result caching |
| Cost Optimisation | ★★★★★ | Zero-cost dev, on-demand everything, lifecycle policies | Kinesis minimum shard cost during demo |
| Sustainability | ★★★★☆ | Serverless (no idle), efficient formats, lifecycle mgmt | No Graviton, no regional carbon optimisation |

---

## Cross-Cutting Architectural Decisions

| Decision | Pillars Impacted | Trade-off |
|----------|-----------------|-----------|
| Serverless-first | Performance, Cost, Sustainability | Higher per-invocation cost at scale vs zero idle cost |
| EventBridge over SNS | Operational Excellence, Reliability | Higher per-event cost vs richer routing and replay |
| SQS per event type | Reliability, Operational Excellence | More resources to manage vs independent scaling and DLQ isolation |
| On-demand Kinesis | Cost, Performance | Minimum shard cost vs no capacity planning |
| Parquet + partitioning | Performance, Cost, Sustainability | Write complexity vs query efficiency |
| LocalStack for dev | Cost, Sustainability | Emulation fidelity gaps vs zero AWS spend |
| OIDC federation | Security | Slightly more complex setup vs no stored credentials |

---

## References

- **Infrastructure:** `infrastructure/modules/`
- **CI/CD:** `.github/workflows/`
- **Lambda consumers:** `src/consumers/`
- **Step Functions:** `infrastructure/modules/step-functions/definitions/`
- **Data lake:** `infrastructure/modules/s3-datalake/`
- **Analytics:** `infrastructure/modules/glue-athena/`
- **Streaming:** `src/streaming/aggregator.py`
- **AI service:** `src/ai_query/service.py`
- **Cost analysis:** `docs/cost-analysis.md`
- **ADRs:** `docs/architecture/`
