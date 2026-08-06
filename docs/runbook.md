# Operational Runbook

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Python | 3.11+ | Lambda runtime, scripts, tests |
| Docker | 24+ | LocalStack container runtime |
| Docker Compose | 2.20+ | Service orchestration |
| Terraform | 1.6+ | Infrastructure as Code |
| AWS CLI | 2.x | AWS service interaction |
| Make | 4.x | Task automation |
| Git | 2.40+ | Version control |

### Python Dependencies

```bash
# Production dependencies
pip install -r requirements.txt

# Development and testing dependencies
pip install -r requirements-dev.txt
```

### AWS Credentials (Demo Deployment Only)

For live AWS deployment, configure OIDC federation via GitHub Actions. For local development, no real AWS credentials are needed — LocalStack handles all emulation.

---

## Local Development Setup

### 1. Clone and Install

```bash
git clone https://github.com/<org>/event-driven-data-platform.git
cd event-driven-data-platform
make setup
```

This runs:
- Python virtual environment creation
- Dependency installation (production + dev)
- Pre-commit hook setup

### 2. Start LocalStack

```bash
docker-compose up -d
```

Verify services are running:

```bash
curl http://localhost:4566/_localstack/health
```

Expected response includes: `eventbridge`, `sqs`, `sns`, `lambda`, `stepfunctions`, `s3`, `glue`, `athena`, `kinesis`, `dynamodb`, `apigateway`, `secretsmanager` — all with status `running` or `available`.

### 3. Provision Infrastructure Locally

```bash
make deploy-local
```

This executes `scripts/deploy_local.py` which runs Terraform against LocalStack endpoints, provisioning:
- EventBridge custom bus and rules
- SQS queues and DLQs
- S3 data lake buckets
- Glue database and crawlers
- Kinesis data stream
- DynamoDB metrics table
- Lambda functions
- Step Functions state machines

### 4. Generate Sample Events

```bash
make generate-sample-events
```

Publishes realistic e-commerce events to the local EventBridge bus for end-to-end testing.

### 5. Verify Local Setup

```bash
# Check events reached SQS queues
aws --endpoint-url=http://localhost:4566 sqs get-queue-attributes \
  --queue-url http://localhost:4566/000000000000/orders-queue \
  --attribute-names ApproximateNumberOfMessages

# Check S3 raw events bucket
aws --endpoint-url=http://localhost:4566 s3 ls s3://raw-events/ --recursive
```

---

## Deploying to AWS (Demo)

### Manual Trigger via GitHub Actions

1. Navigate to **Actions** → **Demo Deployment** workflow
2. Click **Run workflow**
3. Select branch (default: `main`)
4. The workflow provisions all infrastructure in dependency order:
   - Phase 1: Networking and S3 buckets
   - Phase 2: SQS queues and EventBridge bus
   - Phase 3: Lambda functions and Step Functions
   - Phase 4: Glue/Athena analytics and Bedrock AI service

### Deployment Outputs

Upon completion, the workflow outputs:
- API Gateway endpoint URLs (Migration Adapter, AI Query Service)
- Sample `curl` commands for each endpoint
- Key resource ARNs (EventBridge bus, Step Functions state machines)
- CloudWatch dashboard URL

### Cost Safety Net

A 4-hour alarm triggers SNS notification if infrastructure remains deployed beyond the expected demo window. Always teardown after demonstrations.

---

## Running Tests

### Unit Tests

```bash
make test-unit
```

Runs Pytest unit tests for all modules with coverage reporting. Target: ≥85% code coverage.

### Property-Based Tests

```bash
make test-property
```

Runs Hypothesis property tests with 50 examples locally (200 in CI). Properties validated:
1. Schema validation correctness
2. Message serialisation round-trip
3. Partial batch failure reporting
4. Structured log completeness
5. Order routing correctness
6. JSON-to-Parquet transformation
7. Partition path generation
8. Streaming aggregation correctness
9. RAG prompt construction completeness
10. Migration translation data preservation
11. Unmapped field preservation

### Integration Tests

```bash
make test-integration
```

Requires LocalStack running. Tests end-to-end event flows:
- EventBridge → SQS → Lambda consumer
- Step Functions workflow execution
- S3 → Glue crawler → Athena query
- Kinesis → aggregation → DynamoDB
- DLQ reprocessing
- Migration adapter → EventBridge

### All Tests

```bash
make test-unit && make test-property && make test-integration
```

### Linting and Formatting

```bash
make lint     # Run black (check), ruff, mypy
make format   # Auto-fix formatting with black and ruff
```

---

## Querying the Data Lake

### Using Named Athena Queries

```bash
# Execute a named query and output as JSON
python scripts/query_runner.py --query daily_order_volume --format json

# Execute with CSV output
python scripts/query_runner.py --query revenue_by_category --format csv

# Available named queries:
#   daily_order_volume        - Orders per day
#   revenue_by_category       - Revenue breakdown by product category
#   avg_order_value_trends    - Average order value over time
#   order_fulfilment_latency  - Time from order to shipment
```

### Using the AI Query Service (Natural Language)

```bash
# Via API Gateway endpoint (demo deployment)
curl -X POST https://<api-id>.execute-api.eu-west-2.amazonaws.com/prod/query \
  -H "Content-Type: application/json" \
  -d '{"question": "What was yesterday total revenue?"}'

# Response includes:
# - generated_sql: The Athena SQL query
# - results: Query result data
# - summary: Natural language answer
```

### Direct Athena Queries (Local)

```bash
aws --endpoint-url=http://localhost:4566 athena start-query-execution \
  --query-string "SELECT event_type, COUNT(*) as count FROM ecommerce_analytics.processed_events GROUP BY event_type" \
  --work-group analytics \
  --result-configuration OutputLocation=s3://query-results/
```

---

## Troubleshooting Dead Letter Queues

### Check DLQ Message Count

```bash
# List all DLQs and their message counts
for queue in orders-dlq payments-dlq shipments-dlq inventory-dlq; do
  echo "$queue:"
  aws --endpoint-url=http://localhost:4566 sqs get-queue-attributes \
    --queue-url "http://localhost:4566/000000000000/$queue" \
    --attribute-names ApproximateNumberOfMessages
done
```

### Inspect DLQ Messages

```bash
# Peek at messages without consuming them (VisibilityTimeout=0)
aws --endpoint-url=http://localhost:4566 sqs receive-message \
  --queue-url "http://localhost:4566/000000000000/orders-dlq" \
  --max-number-of-messages 5 \
  --visibility-timeout 0
```

### Reprocess DLQ Messages

```bash
# Reprocess all messages from orders DLQ back to orders queue
python -c "
from src.dlq.reprocessor import DLQReprocessor
import boto3
client = boto3.client('sqs', endpoint_url='http://localhost:4566')
reprocessor = DLQReprocessor(client)
result = reprocessor.reprocess(
    dlq_url='http://localhost:4566/000000000000/orders-dlq',
    source_queue_url='http://localhost:4566/000000000000/orders-queue',
    max_messages=10
)
print(f'Reprocessed: {result.success_count}, Failed: {result.failure_count}')
"
```

### Common DLQ Issues

| Symptom | Likely Cause | Resolution |
|---------|-------------|------------|
| Messages accumulate in DLQ | Consumer Lambda error | Check CloudWatch logs for error details |
| Schema validation failures | Producer sending malformed events | Review event payload against JSON Schema |
| Timeout errors | Downstream service slow/unavailable | Check Lambda timeout settings, verify downstream health |
| Deserialization failures | Message format mismatch | Compare message format against expected schema |

---

## Teardown

### Local Environment

```bash
make teardown-local   # Destroy Terraform resources in LocalStack
docker-compose down   # Stop LocalStack container
```

### AWS Demo Environment

```bash
# Via GitHub Actions (preferred)
# The demo workflow includes an automatic teardown step

# Manual teardown if needed
cd infrastructure
terraform destroy -var-file=environments/demo.tfvars -auto-approve
```

### Verification After Teardown

```bash
# Verify no resources remain (AWS)
aws resourcegroupstaggingapi get-resources \
  --tag-filters Key=Project,Values=event-driven-data-platform \
  --region eu-west-2

# Expected: empty ResourceTagMappingList
```

---

## Monitoring and Alerts

### CloudWatch Dashboards

- **Processing Metrics**: Messages processed/failed per consumer, processing duration
- **DLQ Health**: Message counts across all dead letter queues
- **Step Functions**: Workflow execution success/failure rates, duration
- **Streaming**: Kinesis iterator age, aggregation latency, DynamoDB write capacity

### Alert Channels

| Alert | Trigger | Notification |
|-------|---------|--------------|
| DLQ Messages | ApproximateNumberOfMessagesVisible > 0 | SNS → Email |
| Workflow Failures | Step Functions execution failed | SNS → Email |
| Demo Cost Safety | Infrastructure running > 4 hours | SNS → Email |
| Lambda Errors | Error rate > 5% over 5 minutes | SNS → Email |

---

## Emergency Procedures

### High DLQ Volume

1. Pause consumer Lambda (set concurrency to 0)
2. Investigate root cause via CloudWatch Logs
3. Fix consumer code or downstream dependency
4. Redeploy consumer Lambda
5. Restore concurrency
6. Reprocess DLQ messages

### Demo Deployment Stuck

1. Check Terraform state: `terraform state list`
2. If stuck on destroy, manually delete blocking resources
3. Run `terraform destroy` again
4. Verify via AWS console that all resources are removed
