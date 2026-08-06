# 📊 Event-Driven Data Platform

> Solutions Architect | EventBridge · Step Functions · Kinesis · Glue/Athena · Bedrock AI

- **Event-Driven Architecture:** EventBridge central bus with schema registry, content-based routing, and 30-day archive for event replay
- **Serverless Processing:** Lambda consumers with SQS event source mappings, partial batch failure reporting, and DLQ handling
- **Workflow Orchestration:** Step Functions managing order lifecycle with parallel processing, retry policies, and Map state for batch items
- **Data Lake Analytics:** Partitioned Parquet on S3 with Glue crawlers and Athena SQL queries for cost-effective serverless analytics
- **Real-Time Streaming:** Kinesis Data Streams with tumbling window aggregations written to DynamoDB for live dashboard metrics
- **AI-Powered Queries:** Natural language to SQL via Bedrock (Claude) using a RAG pattern with schema context injection
- **Zero-Cost Model:** Full platform runs locally with LocalStack/Docker; on-demand AWS demo costs < £3/session
- **Property-Based Testing:** Hypothesis tests verifying 11 correctness properties across all core modules

[![Tests](https://img.shields.io/badge/tests-unit%2C_property%2C_integration-brightgreen)](https://github.com/Steven-Owen-21/event-driven-data-platform/actions)
[![Property Tests](https://img.shields.io/badge/property_tests-11_invariants-blueviolet)](https://github.com/Steven-Owen-21/event-driven-data-platform)
[![AWS](https://img.shields.io/badge/AWS-Serverless%2FEvent--Driven-orange?logo=amazonaws)](https://github.com/Steven-Owen-21/event-driven-data-platform)
[![Cost](https://img.shields.io/badge/monthly_cost-%3C_%C2%A33_(demo_only)-green)](https://github.com/Steven-Owen-21/event-driven-data-platform)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

---

## 🎯 What This Project Demonstrates

| Skill Area | Components |
|:-----------|:-----------|
| 📡 Event-Driven Architecture | EventBridge bus, schema registry, content-based routing, event archive |
| ⚡ Serverless Compute | Lambda consumers, SQS event source mappings, partial batch failures |
| 🔄 Workflow Orchestration | Step Functions (Standard), parallel processing, Map state, retries |
| 🏗️ Infrastructure as Code | 9 Terraform modules, multi-environment workspaces, remote state |
| 🗄️ Data Lake | S3 Parquet storage, Glue crawlers, Athena workgroups, partition strategy |
| 📈 Real-Time Streaming | Kinesis Data Streams, tumbling window aggregation, DynamoDB metrics |
| 🤖 AI/ML Integration | Bedrock Claude, RAG pattern, natural language to SQL translation |
| 🔀 Migration Patterns | Strangler Fig pattern, REST-to-EventBridge adapter, field preservation |
| 🧪 Testing | Unit (Pytest), property-based (Hypothesis, 11 invariants), integration (LocalStack) |
| 📝 Documentation | ADRs, runbooks, architecture diagrams, cost analysis, Well-Architected review |

---

## 🏗️ System Architecture

```mermaid
graph TB
    subgraph "Event Producers"
        EP1[Order Service Lambda]
        EP2[Payment Service Lambda]
        EP3[Inventory Service Lambda]
        MA[Migration Adapter<br/>REST → Events]
    end

    subgraph "Event Bus Layer"
        EB[EventBridge<br/>ecommerce-analytics bus]
        SR[Schema Registry]
        AR[Event Archive<br/>30-day retention]
    end

    subgraph "Queue Layer"
        SQ1[SQS: Orders Queue]
        SQ2[SQS: Payments Queue]
        SQ3[SQS: Shipments Queue]
        SQ4[SQS: Inventory Queue]
        DLQ[Dead Letter Queues<br/>with CloudWatch Alarms]
    end

    subgraph "Compute Layer"
        LC1[Lambda: Order Consumer]
        LC2[Lambda: Payment Consumer]
        LC3[Lambda: Shipment Consumer]
        LC4[Lambda: Inventory Consumer]
        SF1[Step Functions:<br/>Order Processing Workflow]
        SF2[Step Functions:<br/>Daily Analytics Pipeline]
    end

    subgraph "Streaming Layer"
        KDS[Kinesis Data Stream<br/>On-Demand]
        KLC[Lambda: Stream Processor<br/>Tumbling Windows]
        DDB[DynamoDB:<br/>Real-time Metrics<br/>TTL 24h]
    end

    subgraph "Data Lake Layer"
        S3R[S3: Raw Events<br/>Versioned]
        S3P[S3: Processed Data<br/>Parquet / Partitioned]
        S3Q[S3: Query Results]
    end

    subgraph "Analytics Layer"
        GC[Glue Crawlers<br/>Daily Schedule]
        GDB[Glue Data Catalog<br/>ecommerce_analytics DB]
        ATH[Athena Workgroup<br/>100MB scan limit]
    end

    subgraph "AI Layer"
        APIGW[API Gateway]
        AIL[Lambda: AI Query Service]
        BDK[Bedrock Claude<br/>RAG Pattern]
    end

    EP1 & EP2 & EP3 --> EB
    MA --> EB
    EB --> SR
    EB --> AR
    EB --> SQ1 & SQ2 & SQ3 & SQ4
    SQ1 --> LC1
    SQ2 --> LC2
    SQ3 --> LC3
    SQ4 --> LC4
    SQ1 & SQ2 & SQ3 & SQ4 -.->|maxReceiveCount=3| DLQ
    LC1 --> SF1
    LC1 & LC2 & LC3 & LC4 --> S3R
    SF2 --> GC
    S3R --> KDS
    KDS --> KLC --> DDB
    S3R --> S3P
    S3P --> GC --> GDB
    GDB --> ATH --> S3Q
    APIGW --> AIL --> BDK
    AIL --> ATH
```

---

## 🔄 Data Flow

```mermaid
sequenceDiagram
    participant Src as Event Source
    participant EB as EventBridge
    participant SQS as SQS Queues
    participant Lambda as Lambda Consumers
    participant SF as Step Functions
    participant S3 as S3 Data Lake
    participant Glue as Glue/Athena
    participant KDS as Kinesis
    participant DDB as DynamoDB
    participant AI as Bedrock AI

    Src->>EB: Publish Order Event
    EB->>EB: Schema validation + routing rules
    EB->>SQS: Route to domain queue
    SQS->>Lambda: Event source mapping (batch)
    Lambda->>S3: Store raw event (JSON)
    Lambda->>SF: Trigger order workflow
    SF->>SF: Validate → Enrich → Pay → Ship
    S3->>S3: Transform → Parquet (partitioned)
    S3->>Glue: Crawler discovers schema
    Glue->>Glue: Update Data Catalog
    
    Note over KDS,DDB: Real-Time Path
    S3->>KDS: Stream raw events
    KDS->>Lambda: Tumbling window (60s)
    Lambda->>DDB: Write aggregated metrics

    Note over AI: AI Query Path
    AI->>Glue: Fetch table schemas (RAG context)
    AI->>AI: NL → SQL translation
    AI->>Glue: Execute via Athena
    AI->>AI: Summarise results
```

---

## 📊 Test Coverage

| Component | Unit | Property | Integration | Coverage |
|:----------|:-----|:---------|:------------|:---------|
| Event Publisher | ✅ | Serialisation roundtrip | EventBridge → SQS flow | 85%+ |
| SQS Consumers | ✅ | Batch failure reporting | Full pipeline | 85%+ |
| Step Functions Tasks | ✅ | — | Workflow execution | 85%+ |
| Parquet Transformer | ✅ | Transform + partition paths | S3 → Glue → Athena | 90%+ |
| Kinesis Aggregator | ✅ | Aggregation correctness | Stream processing | 90%+ |
| AI Query Service | ✅ | RAG prompt construction | — | 85%+ |
| Migration Adapter | ✅ | Data preservation + unmapped fields | Adapter pipeline | 90%+ |
| DLQ Reprocessor | ✅ | — | Reprocessing flow | 85%+ |
| Event Routing | ✅ | Routing correctness | — | 90%+ |

**Property Invariants (Hypothesis, 50+ examples each):**
1. Schema validation accepts all valid events and rejects all invalid events
2. Serialisation roundtrip preserves all event data through JSON encoding
3. Batch failure reporting returns exactly the failed message IDs
4. Parquet transformation preserves all fields and types
5. Partition paths always match `year=YYYY/month=MM/day=DD` format
6. Kinesis tumbling window aggregations are mathematically consistent
7. Event routing rules map every event type to the correct queue
8. RAG prompts always include table schemas and query constraints
9. Migration adapter preserves all legacy fields in the output event
10. Structured logging always produces valid JSON with required fields
11. Unmapped legacy fields are captured in metadata without data loss

---

## 🚀 Quick Start

### Prerequisites

- [Python](https://www.python.org/) 3.11+
- [Docker](https://docs.docker.com/get-docker/) & Docker Compose v2+
- [Terraform](https://www.terraform.io/downloads) v1.5+
- [AWS CLI](https://aws.amazon.com/cli/) v2 (for demo deployments only)

### Local Development

```bash
# Clone
git clone https://github.com/Steven-Owen-21/event-driven-data-platform.git
cd event-driven-data-platform

# Install dependencies
make setup

# Start LocalStack and supporting services
docker compose up -d

# Provision infrastructure locally
make deploy-local

# Generate sample events
make generate-sample-events

# Verify
curl http://localhost:4566/_localstack/health
```

### Running Tests

```bash
# Unit tests
make test-unit

# Property-based tests (Hypothesis, 50 examples)
make test-property

# Integration tests (requires LocalStack)
make test-integration

# All tests
make test

# Lint and format
make lint
make format
```

### Demo Deployment (Real AWS)

```bash
# One-command deploy via GitHub Actions
gh workflow run demo.yml

# Deploys in ~10 mins → outputs API Gateway URL → auto-teardown after demo
```

---

## 💰 Cost Model

| Scenario | Cost | Notes |
|:---------|:-----|:------|
| Local development | **£0** | Docker + LocalStack |
| CI pipeline runs | **£0** | GitHub Actions free (public repo) |
| Single demo (2 hours) | **< £3** | Lambda + EventBridge + S3 + Glue + Athena |
| Monthly ongoing | **£0** | No always-on infrastructure |

All services serverless with pay-per-use pricing. 4-hour cost safety alert prevents forgotten infrastructure. DynamoDB and S3 within Free Tier for demo volumes.

---

## 📁 Project Structure

```
event-driven-data-platform/
├── .github/workflows/
│   ├── ci.yml                  # PR: lint → test → security-scan → plan
│   ├── cd.yml                  # Deploy: build → staging → teardown
│   └── demo.yml                # One-command demo deploy & teardown
├── src/
│   ├── producers/              # Event publisher (validate + publish to EventBridge)
│   ├── consumers/              # SQS Lambda consumers with partial batch failure
│   ├── orchestration/          # Step Functions task Lambdas (validate, enrich, pay, ship)
│   ├── transformation/         # JSON → Parquet transformer with partition paths
│   ├── streaming/              # Kinesis aggregator (tumbling window metrics)
│   ├── ai_query/               # Bedrock RAG service (NL → SQL → summarise)
│   ├── migration/              # Legacy REST → EventBridge adapter
│   ├── dlq/                    # Dead Letter Queue reprocessor
│   ├── schemas/                # JSON Schema definitions + validator
│   └── models/                 # Domain data models and event types
├── infrastructure/
│   ├── modules/
│   │   ├── eventbridge/        # Event bus, rules, archive, schema registry
│   │   ├── sqs/                # Queues, DLQs, alarms, policies
│   │   ├── lambda/             # Functions, layers, event source mappings
│   │   ├── step-functions/     # State machines + ASL definitions
│   │   ├── s3-datalake/        # Buckets, lifecycle, encryption
│   │   ├── glue-athena/        # Crawlers, catalog, workgroup
│   │   ├── kinesis/            # Stream, DynamoDB metrics table
│   │   ├── bedrock-ai/         # AI service, API Gateway
│   │   └── sns/                # Notifications
│   └── environments/           # dev.tfvars, demo.tfvars
├── tests/
│   ├── unit/                   # Pytest unit tests (≥85% coverage)
│   ├── property/               # Hypothesis property-based tests (11 properties)
│   └── integration/            # End-to-end tests against LocalStack
├── scripts/                    # Deploy, teardown, query runner
├── queries/                    # Named SQL files for Athena analytics
├── docs/                       # Architecture, ADRs, runbook, cost analysis
├── docker-compose.yml          # LocalStack configuration
├── Makefile                    # Developer workflow targets
├── pyproject.toml              # Python project config (black, ruff, mypy, pytest)
├── requirements.txt            # Production dependencies
└── requirements-dev.txt        # Dev/test dependencies
```

---

## 🛡️ Technology Stack

| Category | Technology | Purpose |
|:---------|:-----------|:--------|
| Language | Python 3.11+ | Lambda functions, data processing, testing |
| IaC | Terraform | 9 modules provisioning event-driven infrastructure |
| Event Bus | Amazon EventBridge | Central event routing with schema registry |
| Queuing | Amazon SQS | Reliable delivery with DLQ and partial batch failures |
| Compute | AWS Lambda | Serverless event processing |
| Orchestration | AWS Step Functions | Multi-step workflow management |
| Storage | Amazon S3 | Data lake (Parquet, partitioned by date) |
| Catalogue | AWS Glue | Schema discovery and data catalog |
| Analytics | Amazon Athena | Serverless SQL over S3 |
| Streaming | Amazon Kinesis | Real-time event aggregation |
| Database | Amazon DynamoDB | Real-time metrics store (TTL 24h) |
| AI/ML | Amazon Bedrock (Claude) | Natural language query translation via RAG |
| Local Dev | Docker + LocalStack | Full AWS emulation at £0 |
| CI/CD | GitHub Actions | Automated lint, test, security scan, deploy |
| Testing | Pytest + Hypothesis | Unit, property-based (11 invariants), integration |
| Linting | Black, Ruff, mypy | Code formatting, linting, type checking |
| Security | Checkov | Terraform security scanning |

---

## 📚 Documentation

| Document | Description |
|:---------|:-----------|
| [ADR-001](docs/architecture/adr/001-event-bus-selection.md) | EventBridge selection over SNS/SQS fan-out |
| [ADR-002](docs/architecture/adr/002-queue-vs-stream.md) | SQS for processing, Kinesis for analytics |
| [ADR-003](docs/architecture/adr/003-step-functions-workflow-type.md) | Standard vs Express workflow type selection |
| [ADR-004](docs/architecture/adr/004-data-lake-format.md) | Parquet format and partition strategy |
| [ADR-005](docs/architecture/adr/005-ai-integration-approach.md) | Bedrock RAG pattern for NL queries |
| [Event Flow](docs/architecture/event-flow.md) | End-to-end event routing architecture |
| [Streaming Path](docs/architecture/streaming-path.md) | Kinesis real-time aggregation design |
| [Data Pipeline](docs/architecture/data-pipeline.md) | S3 → Glue → Athena pipeline design |
| [Cost Analysis](docs/cost-analysis.md) | Cost at 100, 10K, and 1M events/day |
| [Runbook](docs/runbook.md) | Deployment, testing, and operational procedures |
| [Strangler Fig Strategy](docs/migration/strangler-fig-strategy.md) | Legacy-to-event-driven migration approach |
| [Kinesis vs SQS](docs/comparison/kinesis-vs-sqs.md) | Stream vs queue comparison with cost analysis |
| [Well-Architected Review](docs/well-architected/review.md) | AWS Well-Architected Framework assessment |

---

## 📄 License

MIT
