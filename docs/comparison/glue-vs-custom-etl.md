# Architecture Comparison: AWS Glue vs Custom Lambda ETL

## Decision Context

The platform transforms raw JSON events into partitioned Parquet format in the data lake and catalogues them for Athena queries. This document analyses AWS Glue (managed ETL) versus custom Lambda-based ETL (which this platform uses) and explains the trade-offs.

---

## Capability Comparison

| Capability | AWS Glue | Custom Lambda ETL |
|------------|----------|-------------------|
| **Schema discovery** | Automatic via Crawlers | Manual schema definition |
| **Schema evolution** | Auto-detects new columns/partitions | Developer manages schema changes |
| **Data Catalog** | Included (crawlers populate tables) | Manually register via API or Terraform |
| **Transformation language** | PySpark, Python Shell, or Ray | Any Lambda-supported language |
| **Execution model** | Managed Spark cluster (DPU-based) | Single-invocation Lambda function |
| **Minimum billing** | 1 DPU-minute (10 DPU minimum for Spark) | 1 ms (128 MB minimum) |
| **Maximum duration** | 48 hours (jobs), 2 hours (crawlers) | 15 minutes |
| **Cold start** | Minutes (cluster provisioning) | Milliseconds to seconds |
| **Batch size** | Millions of records per job | Up to batch size from event source |
| **Streaming support** | Glue Streaming (micro-batch, Spark) | Event-driven (record at a time or small batch) |
| **Job orchestration** | Glue Workflows or Step Functions | Step Functions, EventBridge rules |
| **Built-in connectors** | S3, JDBC, DynamoDB, Kinesis, Kafka, Redshift | Requires custom boto3/SDK code |
| **Monitoring** | Glue Console, CloudWatch metrics | CloudWatch Logs + custom metrics |
| **Error handling** | Job-level retry, bookmark for incremental | Per-record error isolation |
| **Data quality** | Glue Data Quality rules (built-in) | Custom validation logic |
| **Development** | Glue Studio visual editor, notebooks | Standard IDE, unit tests, local execution |
| **Local testing** | Limited (local Spark required) | Full local testing (no AWS dependencies) |
| **Infrastructure** | Managed (no servers to provision) | Managed (Lambda is serverless) |

---

## Cost Analysis: eu-west-2 (London) Pricing

### AWS Glue

| Component | Price |
|-----------|-------|
| ETL job (per DPU-hour) | £0.38/DPU-hour |
| Minimum DPUs (Spark) | 10 DPUs |
| Minimum DPUs (Python Shell) | 0.0625 DPU (1/16th) |
| Crawler (per DPU-hour) | £0.38/DPU-hour |
| Minimum billing | 1 minute per run |
| Data Catalog storage | Free (first 1M objects) |
| Data Catalog requests | Free (first 1M requests/month) |
| Glue Studio | Free |

### Custom Lambda ETL

| Component | Price |
|-----------|-------|
| Lambda invocations | £0.17/million requests |
| Lambda duration (128 MB) | £0.0000017/ms |
| Lambda duration (256 MB) | £0.0000033/ms |
| Lambda duration (512 MB) | £0.0000067/ms |
| Free tier | 1M requests + 400,000 GB-seconds/month |
| S3 PUT requests | £0.0046/1,000 requests |

---

## Cost at Scale Points

### Scenario: 100 Events/Day (Development)

| Approach | Monthly Cost | Notes |
|----------|-------------|-------|
| **Glue Spark job (daily)** | **£3.46** | 30 runs × 1 min minimum × 10 DPU × £0.38/DPU-hr ÷ 60 |
| **Glue Python Shell (daily)** | **£0.01** | 30 runs × 1 min × 0.0625 DPU × £0.38/DPU-hr ÷ 60 |
| **Glue Crawler (daily)** | **£0.57** | 30 runs × ~30s (rounds to 1 min) × 3 DPU |
| **Custom Lambda** | **£0.00** | ~3K invocations, <100ms each (within free tier) |

**Winner: Custom Lambda** — Zero cost vs minimum £0.58/month for Glue.

---

### Scenario: 10,000 Events/Day (Staging)

| Approach | Monthly Cost | Notes |
|----------|-------------|-------|
| **Glue Spark job (daily)** | **£3.46** | Same minimum billing (job finishes in seconds) |
| **Glue Python Shell (daily)** | **£0.01** | Same minimum billing |
| **Glue Crawler (daily)** | **£0.57** | New partitions detected quickly |
| **Custom Lambda** | **£0.00** | ~300K invocations, still within free tier |

**Winner: Custom Lambda** — Event-driven processing costs nothing; Glue's minimum billing applies regardless of data volume.

---

### Scenario: 1,000,000 Events/Day (Production)

| Approach | Monthly Cost | Notes |
|----------|-------------|-------|
| **Glue Spark job (hourly)** | **£45.60** | 720 runs × 1 min × 10 DPU |
| **Glue Python Shell (hourly)** | **£0.29** | 720 runs × 1 min × 0.0625 DPU |
| **Glue Crawler (daily)** | **£0.57** | Partitions well-structured |
| **Custom Lambda (256 MB, 200ms avg)** | **£19.80** | 30M invocations × 200ms |

**Winner: Glue Python Shell for batch** — But only if records are batched into hourly files. Lambda is cheaper for real-time per-record processing.

---

### Scenario: 10,000,000 Events/Day (High-Volume Production)

| Approach | Monthly Cost | Notes |
|----------|-------------|-------|
| **Glue Spark job (hourly)** | **£54.72** | 720 runs × 2 min × 10 DPU (larger dataset) |
| **Custom Lambda (256 MB, 200ms avg)** | **£198.00** | 300M invocations × 200ms |
| **Custom Lambda (batch of 10, 500ms)** | **£29.70** | 30M invocations × 500ms |

**Winner: Glue Spark** — At very high volumes, batch processing amortises Glue's minimum cost. Per-record Lambda becomes expensive.

---

## Cost Summary

| Volume | Glue Spark (daily) | Glue Python Shell | Custom Lambda | Winner |
|--------|-------------------:|------------------:|--------------:|--------|
| 100/day | £3.46 | £0.01 | £0.00 | Lambda |
| 10K/day | £3.46 | £0.01 | £0.00 | Lambda |
| 100K/day | £3.46 | £0.01 | £1.98 | Glue PS |
| 1M/day | £45.60 | £0.29 | £19.80 | Glue PS |
| 10M/day | £54.72 | £0.29 | £29.70* | Glue PS |

*Lambda with batching (10 records per invocation)

---

## When to Choose AWS Glue

Use Glue when you need:

1. **Automatic schema discovery** — Crawlers detect schema changes, new partitions, and data format without code
2. **Large-scale batch transformations** — Processing millions of records in a single job (ETL, data warehouse loads)
3. **Spark ecosystem** — Complex transformations requiring joins, aggregations, or ML feature engineering across large datasets
4. **Built-in data quality** — Glue Data Quality rules for automated validation without custom code
5. **Visual ETL development** — Glue Studio for non-developer data engineers
6. **Complex schema evolution** — Automatic handling of schema drift and new columns

**When Glue Crawlers add value:**
- The platform uses Glue Crawlers (not Glue ETL jobs) to populate the Data Catalog from the Parquet files Lambda writes. This is the optimal hybrid: Lambda for real-time transformation, Crawlers for catalogue maintenance.

---

## When to Choose Custom Lambda ETL

Use custom Lambda when you need:

1. **Real-time, per-record processing** — Transform events as they arrive (sub-second latency)
2. **Zero cost at low volume** — Free tier covers development and small-scale production
3. **Event-driven architecture** — Natural fit with SQS/Kinesis event sources
4. **Full local testing** — Unit and property tests without AWS dependencies or Spark
5. **Per-record error isolation** — Failed records handled individually (DLQ, error prefix) without failing entire batch
6. **Simple transformations** — JSON → Parquet conversion, field mapping, validation
7. **Minimal operational overhead** — No DPU sizing, no cluster warm-up, no Spark debugging

**Platform usage:** Custom Lambda ETL is chosen because:
- Events arrive continuously via SQS (not in batch files)
- Each event is validated and transformed independently
- Failed events route to error prefix without affecting others
- Processing time per event is <200ms (well within Lambda limits)
- Full local testing with pytest and Hypothesis
- Zero cost during development (LocalStack)

---

## Decision Matrix

| Requirement | Choose | Reasoning |
|-------------|--------|-----------|
| Real-time event transformation | Lambda | Event-driven, sub-second latency |
| Bulk historical data reprocessing | Glue Spark | Efficient at processing TB-scale data |
| Schema discovery for data lake | Glue Crawler | Auto-detects partitions and schema |
| Per-record error isolation | Lambda | DLQ and error prefix per message |
| Zero-cost development | Lambda | Free tier + LocalStack |
| Complex multi-table joins | Glue Spark | Distributed computing for large joins |
| Property-based testing | Lambda | Standard pytest/Hypothesis workflow |
| Visual ETL for data engineers | Glue Studio | No-code/low-code interface |
| Sub-second processing latency | Lambda | No cluster warm-up time |
| Cost at >1M records/batch | Glue | Amortised DPU cost beats per-record Lambda |

---

## Architecture: Hybrid Approach in This Platform

```
Events arrive continuously
         │
         ▼
┌─────────────────────────────────────────────────┐
│         Custom Lambda ETL (Real-Time)            │
│                                                   │
│  SQS ──▶ Transformation Lambda ──▶ S3 Parquet   │
│              │                                    │
│              ├── Validate against JSON Schema     │
│              ├── Convert JSON → Parquet           │
│              ├── Generate partition path           │
│              └── Write to s3://processed/...      │
│                                                   │
│  Invalid events ──▶ S3 Error Prefix              │
│                                                   │
│  Why Lambda: real-time, per-record, testable     │
└─────────────────────────────────────────────────┘
         │
         ▼ (Parquet files accumulate)
┌─────────────────────────────────────────────────┐
│         Glue Crawler (Daily Schedule)             │
│                                                   │
│  Scans s3://processed/ partitions                 │
│  Detects new year/month/day/event_type paths     │
│  Updates Glue Data Catalog tables                 │
│  No transformation — cataloguing only             │
│                                                   │
│  Why Crawler: auto-discovers partitions          │
└─────────────────────────────────────────────────┘
         │
         ▼
┌─────────────────────────────────────────────────┐
│         Athena Queries                            │
│                                                   │
│  Uses Glue Data Catalog for table metadata        │
│  Partition pruning via year/month/day             │
│  Columnar scan via Parquet                        │
│                                                   │
│  AI Query Service uses same catalogue             │
└─────────────────────────────────────────────────┘
```

---

## Key Trade-offs for This Platform

| Factor | Custom Lambda (chosen) | Glue ETL (alternative) |
|--------|----------------------|----------------------|
| Processing model | Per-record, real-time | Batch, scheduled |
| Latency (event → queryable) | Seconds (next crawler run for catalogue) | Minutes to hours (job schedule) |
| Error handling | Per-record isolation (error prefix) | Job-level failure (reprocess entire batch) |
| Local testing | pytest + Hypothesis (full coverage) | Requires local Spark or mocking |
| Cost at demo volume | £0.00 (free tier) | £0.58+/month minimum |
| Operational complexity | Standard Lambda ops | DPU sizing, Spark tuning, job monitoring |
| Scalability ceiling | Lambda concurrency limits (thousands/sec) | Spark scales to petabytes |
| Schema validation | Custom (jsonschema + property tests) | Built-in Glue Data Quality |

**Verdict:** Custom Lambda ETL is the optimal choice for this platform because events arrive continuously (not in batches), per-record error isolation is architecturally important, the transformation is simple (JSON → Parquet), and the zero-cost development model requires local testability. Glue Crawlers complement Lambda by handling catalogue maintenance without requiring Glue ETL jobs.

---

## When to Migrate from Lambda to Glue

Consider migrating to Glue ETL if:

1. **Volume exceeds 10M events/day** — Lambda per-invocation costs exceed Glue batch processing
2. **Transformations become complex** — Multi-source joins, aggregations, or ML feature engineering
3. **Batch reprocessing needed** — Reprocess months of historical data (Lambda would timeout)
4. **Team includes data engineers** — Glue Studio provides visual development experience
5. **Schema drift is frequent** — Glue's automatic schema evolution reduces maintenance

The migration path is straightforward:
- Lambda continues writing to S3 (real-time ingestion)
- Glue jobs run on schedule to perform complex transformations on accumulated data
- Both write to the same partitioned structure
- Crawlers catalogue output regardless of which wrote it

---

## References

- **Transformation Lambda:** `src/transformation/parquet_writer.py`
- **Partition generator:** `src/transformation/partition.py`
- **Glue Terraform module:** `infrastructure/modules/glue-athena/main.tf`
- **Property tests (transformation):** `tests/property/test_transformation.py`
- **Property tests (partition path):** `tests/property/test_partition_path.py`
- **Well-Architected review:** `docs/well-architected/review.md`
