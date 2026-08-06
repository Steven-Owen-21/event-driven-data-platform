# Skills Matrix: Components → Solutions Architect Competencies

This document maps each platform component to specific AWS Solutions Architect Professional competencies commonly listed in job descriptions (£50–70K range, UK market).

## Competency Coverage Summary

| SA Competency | Components Demonstrating | Depth |
|---------------|--------------------------|-------|
| Event-Driven Architecture | EventBridge, SQS, SNS, Lambda consumers | Expert |
| Serverless Computing | Lambda, Step Functions, Athena, Glue | Expert |
| Data Lakes & Analytics | S3, Glue, Athena, Parquet, Kinesis | Expert |
| Infrastructure as Code | Terraform modules, environments, CI/CD | Expert |
| CI/CD & DevOps | GitHub Actions, multi-stage pipeline, OIDC | Advanced |
| Security & IAM | Least-privilege roles, encryption, OIDC federation | Advanced |
| Cost Optimisation | On-demand pricing, lifecycle policies, zero-cost dev | Advanced |
| Migration Patterns | Strangler Fig, Migration Adapter, phased plan | Advanced |
| AI/ML Integration | Bedrock RAG, text-to-SQL, prompt engineering | Intermediate |
| Real-Time Streaming | Kinesis, tumbling windows, DynamoDB TTL | Advanced |

---

## Detailed Component Mapping

### 1. EventBridge Central Event Bus

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| Event-driven architecture design | Custom event bus with content-based routing rules per event type |
| Schema governance | Schema Registry with JSON Schema validation before publish |
| Decoupling and extensibility | Producers and consumers share no direct dependencies |
| Event replay and recovery | 30-day archive with replay capability for disaster recovery |
| Access control | Resource policies restricting publish to authorised IAM roles |

**Interview talking points:** Fan-out patterns, event schema evolution, content-based filtering vs prefix matching, archive-driven replay for debugging production issues.

---

### 2. SQS Queues with Dead Letter Queues

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| Fault-tolerant messaging | DLQ with maxReceiveCount=3, CloudWatch alarms, reprocessing Lambda |
| Asynchronous processing | Decoupled queue-per-event-type enabling independent scaling |
| Retry strategies | Visibility timeout (60s) providing automatic retry with backoff |
| Operational monitoring | CloudWatch alarms on DLQ depth with SNS alerting |
| Security | Queue policies restricting producers to EventBridge service principal |

**Interview talking points:** Exactly-once vs at-least-once, poison pill handling, queue vs topic patterns, visibility timeout tuning, FIFO vs Standard trade-offs.

---

### 3. Lambda Event Consumers

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| Serverless compute patterns | SQS-triggered Lambdas with batch processing (batch size 10) |
| Error handling at scale | Partial batch failure (ReportBatchItemFailures) preventing re-processing of successful messages |
| Observability | Structured JSON logging, custom CloudWatch metrics per event type |
| Concurrency management | Per-function concurrency limits (max 10) preventing downstream overload |
| Code reusability | Shared Lambda layers for SDK extensions and utilities |

**Interview talking points:** Cold starts, partial batch response, concurrency reservation vs provisioned concurrency, Lambda Powertools, structured logging best practices.

---

### 4. Step Functions Orchestration

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| Workflow orchestration | Multi-step order lifecycle: validate → enrich → pay → fulfil |
| Error handling patterns | Retry with exponential backoff (rate 2.0, max 3), catch blocks, error state |
| Human-in-the-loop | waitForTaskToken callback for high-value order approval (>£500) |
| Parallel processing | Concurrent inventory reservation + payment capture (30s timeout) |
| Dynamic iteration | Map state processing order line items (max concurrency 5) |
| Timeout management | 5-minute workflow timeout with graceful error transition |
| Analytics orchestration | Daily pipeline: Glue crawlers → Athena queries → S3 results → notification |

**Interview talking points:** Standard vs Express workflows, callback patterns, distributed saga pattern, state machine design, execution history retention, cost at scale.

---

### 5. S3 Data Lake

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| Data lake architecture | Tiered storage: raw events → processed Parquet → query results |
| Data partitioning | Hive-style partitioning (year/month/day/event_type) for query performance |
| Lifecycle management | Glacier Deep Archive after 90 days, delete results after 7 days |
| Cost optimisation | Intelligent-Tiering on processed data, lifecycle for raw data |
| Data governance | Versioning on raw bucket, SSE-S3 encryption, deny unencrypted uploads |
| Data quality | Schema validation before write, invalid events routed to error prefix |

**Interview talking points:** Lakehouse architecture, partition pruning with Athena, columnar format benefits, Parquet vs ORC, data mesh vs centralised lake, S3 storage class selection.

---

### 6. Glue & Athena Analytics

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| Serverless analytics | Athena SQL over S3 with no provisioned infrastructure |
| Data cataloguing | Glue crawlers auto-discovering schema from Parquet partitions |
| Query optimisation | Columnar format (Parquet), partitioning, 100MB per-query scan limit |
| Cost control | Scan limits, query result reuse, partitioned data reducing scans |
| Scheduled processing | Daily crawler schedule for new partition discovery |

**Interview talking points:** Athena pricing model (per-TB scanned), partition projection vs crawlers, Glue ETL vs Lambda, data catalog sharing across accounts, Athena federated queries.

---

### 7. Kinesis Real-Time Streaming

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| Stream processing | Tumbling window aggregations (1-min, 5-min) over order events |
| Real-time analytics | Sub-second event processing with DynamoDB metrics store |
| Capacity planning | On-demand mode eliminating shard management overhead |
| Poison record handling | Skip-and-continue pattern preserving stream progress |
| TTL-based data lifecycle | DynamoDB TTL (24h) auto-expiring stale aggregations |

**Interview talking points:** Kinesis vs Kafka vs SQS decision matrix, shard splitting/merging, enhanced fan-out, iterator age monitoring, exactly-once with deduplication.

---

### 8. Bedrock AI Query Service (RAG)

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| AI/ML integration | Bedrock Claude for natural language to SQL translation |
| RAG pattern | Schema context + example queries as retrieval-augmented prompt |
| API design | REST endpoint accepting NL questions, returning structured responses |
| Cost governance | 100MB scan limit on generated queries, audit logging |
| Error resilience | Retry on SQL failure: error fed back to model for self-correction |

**Interview talking points:** RAG vs fine-tuning, prompt engineering for text-to-SQL, Bedrock vs SageMaker, guardrails for generated queries, token cost estimation.

---

### 9. Migration Adapter (Strangler Fig)

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| Legacy migration strategy | Strangler Fig pattern with phased migration plan |
| API translation | REST → EventBridge adapter with configurable field mapping |
| Data preservation | Unmapped legacy fields preserved in metadata for audit |
| Migration metrics | Success rate, latency, legacy vs native proportion tracking |
| Backward compatibility | Legacy systems continue operating during migration |

**Interview talking points:** Strangler Fig vs Big Bang, anti-corruption layer, dual-write patterns, feature flags for gradual cutover, rollback strategies.

---

### 10. Terraform Infrastructure as Code

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| IaC best practices | Modular structure (8 modules), reusable components, environment separation |
| State management | Remote backend configuration for team collaboration |
| Environment parity | dev.tfvars / demo.tfvars with identical module structure |
| Security scanning | Checkov/tfsec integration in CI pipeline (fail on HIGH/CRITICAL) |
| Dependency ordering | Module outputs wired as inputs maintaining deployment sequence |

**Interview talking points:** Terraform vs CDK vs CloudFormation, state locking, module versioning, workspace vs environment strategy, drift detection.

---

### 11. CI/CD Pipeline

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| Multi-stage pipeline | lint → unit-test → property-test → security-scan → build → integration-test |
| PR quality gates | Automated checks blocking merge on failure |
| Security-first | OIDC federation (no stored keys), security scanning, least-privilege |
| Testing strategy | Unit + property + integration pyramid with coverage thresholds |
| Deployment automation | One-click demo deploy with automatic teardown |

**Interview talking points:** OIDC vs long-lived credentials, pipeline-as-code, environment promotion, blue-green vs canary, rollback strategies, GitHub Actions vs CodePipeline.

---

### 12. Testing & Quality

| Job Requirement | How This Component Demonstrates It |
|-----------------|-------------------------------------|
| Property-based testing | 11 Hypothesis properties validating universal invariants |
| Integration testing | End-to-end flows against LocalStack without AWS cost |
| Test-driven development | Tests written alongside implementation code |
| Code quality | black + ruff + mypy enforced in CI pipeline |
| Cost-effective testing | LocalStack eliminating AWS charges for development/testing |

**Interview talking points:** Property-based vs example-based testing, test pyramid, LocalStack vs mocking, infrastructure testing patterns, chaos engineering for resilience.

---

## Mapping to Common Job Listing Requirements

### "Design and implement event-driven architectures"
→ Components 1, 2, 3, 9 (EventBridge bus, SQS queues, Lambda consumers, Migration Adapter)

### "Build scalable serverless solutions on AWS"
→ Components 3, 4, 6, 7, 8 (Lambda, Step Functions, Athena, Kinesis, Bedrock)

### "Implement data lake and analytics solutions"
→ Components 5, 6, 7 (S3 partitioned lake, Glue/Athena, Kinesis real-time)

### "Define infrastructure as code using Terraform or CloudFormation"
→ Component 10 (8 Terraform modules with environment separation)

### "Implement CI/CD pipelines with automated testing"
→ Components 11, 12 (GitHub Actions multi-stage, Hypothesis PBT, LocalStack integration)

### "Apply Well-Architected Framework principles"
→ All components (documented review covering all six pillars)

### "Design migration strategies for legacy systems"
→ Component 9 (Strangler Fig pattern with phased plan and working adapter)

### "Implement cost-effective solutions"
→ All components (zero-cost dev model, on-demand pricing, lifecycle policies, scan limits)

### "Integrate AI/ML services into solutions"
→ Component 8 (Bedrock RAG pattern for natural language analytics)

### "Design for operational excellence and observability"
→ Components 3, 4, 11 (structured logging, CloudWatch metrics, DLQ alerting, runbook)
