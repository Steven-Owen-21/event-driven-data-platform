# Strangler Fig Migration Strategy

## Overview

This document describes a phased migration approach for moving a hypothetical legacy monolithic e-commerce system to the event-driven platform. The strategy follows the **Strangler Fig** pattern — incrementally replacing the legacy system by routing traffic through new components rather than performing a high-risk "big bang" rewrite.

The name comes from the strangler fig tree, which grows around its host tree and eventually replaces it. Applied to software, each phase wraps more of the legacy system until the legacy code can be safely decommissioned.

---

## Current State: Legacy Monolith

```
┌─────────────────────────────────────────────┐
│           Legacy E-Commerce Monolith         │
│                                              │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐   │
│  │  Order   │  │ Payment  │  │Inventory │   │
│  │  Module  │  │  Module  │  │  Module  │   │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘   │
│       │              │              │         │
│       └──────────────┼──────────────┘         │
│                      │                         │
│              ┌───────▼───────┐                 │
│              │  Monolith DB  │                 │
│              │  (PostgreSQL) │                 │
│              └───────────────┘                 │
└─────────────────────────────────────────────┘

External Consumers:
- Internal dashboards calling REST API
- Partner integrations using REST API
- Batch reporting jobs reading directly from DB
```

**Pain Points:**
- Deployments require full system downtime
- Shared database creates tight coupling between modules
- Scaling requires scaling everything, not just bottlenecks
- Analytics require slow, complex SQL over operational database
- No event history — cannot replay or audit past state changes

---

## Target State: Event-Driven Platform

```
┌─────────────────────────────────────────────────────┐
│              Event-Driven Data Platform              │
│                                                      │
│  EventBridge ──→ SQS ──→ Lambda Consumers           │
│      │                                               │
│      └──→ Step Functions (Order Workflow)            │
│                                                      │
│  Kinesis ──→ Real-Time Aggregations ──→ DynamoDB    │
│                                                      │
│  S3 Data Lake ──→ Glue ──→ Athena ──→ Bedrock AI    │
└─────────────────────────────────────────────────────┘
```

---

## Migration Phases

### Phase 0: Preparation (Weeks 1–2)

**Goal:** Establish infrastructure foundation without touching the legacy system.

**Actions:**
1. Deploy the event-driven platform infrastructure to AWS (Terraform apply)
2. Deploy the Migration Adapter Lambda behind API Gateway
3. Configure the field mapping (`src/migration/field_mapping.json`) to translate legacy REST payloads to platform events
4. Set up monitoring: CloudWatch dashboards, DLQ alarms, SNS alerts
5. Load historical order data into S3 Data Lake (one-time backfill)
6. Run Glue crawlers to populate Data Catalog from backfilled data

**Success Criteria:**
- Platform infrastructure provisioned and healthy
- Migration Adapter accepting and translating test requests
- Historical data queryable via Athena
- Zero impact to legacy system

```
Legacy System ──→ Monolith DB
                          (unchanged, platform running in parallel)
Event Platform ──→ S3 Data Lake (backfilled)
```

---

### Phase 1: Dual-Write (Weeks 3–6)

**Goal:** Route all incoming requests through the Migration Adapter while legacy system continues to handle them. Both systems receive every event.

**Architecture:**

```
External Requests
      │
      ├──→ Legacy REST API ──→ Monolith DB (primary, unchanged)
      │
      └──→ Migration Adapter ──→ EventBridge ──→ Platform
                                                     │
                                                     └──→ S3 Data Lake
```

**Implementation:**

1. **Add a proxy layer** (API Gateway or load balancer) that duplicates requests to both the legacy API and the Migration Adapter
2. The Migration Adapter translates the REST payload and publishes to EventBridge
3. EventBridge routes to SQS → Lambda consumers → S3 Data Lake
4. New analytics consumers (Glue/Athena/Bedrock) run against platform data

**Migration Adapter Role:**
- Maps legacy fields to platform schema (see `src/migration/field_mapping.json`)
- Preserves unmapped fields in `metadata.legacy_fields`
- Emits metrics: `translation_success_rate`, `legacy_endpoint_proportion`

**Validation:**
- Compare query results between legacy DB reports and Athena queries
- Assert event counts match between legacy and platform for the same time window
- Monitor `translation_success_rate` metric — target >99.9%

**Rollback:** Disable the proxy split; all traffic returns to legacy API only.

---

### Phase 2: Legacy Adapter (Weeks 7–12)

**Goal:** Migrate internal analytics and reporting consumers to read from the event platform instead of the legacy database.

**Architecture:**

```
External Requests ──→ Proxy ──→ Legacy REST API ──→ Monolith DB
                           └──→ Migration Adapter ──→ EventBridge ──→ Platform

Internal Analytics ──→ Athena (platform) [MIGRATED from direct DB queries]
Partner Dashboards ──→ AI Query Service / Athena [MIGRATED from legacy API]
```

**Migration Steps:**

1. **Migrate internal dashboards** from legacy DB SQL to Athena queries via `scripts/query_runner.py`
2. **Enable AI Query Service** for business users replacing ad-hoc SQL against production DB
3. **Migrate batch reporting jobs** to read from S3 Data Lake (Parquet) instead of PostgreSQL
4. **Partner integrations** updated to consume from the platform API where possible

**Feature Flag Strategy:**
```python
# In each reporting tool, use a feature flag
if feature_flags.is_enabled("USE_EVENT_PLATFORM_ANALYTICS"):
    results = athena_runner.execute("daily_order_volume")
else:
    results = legacy_db.query("SELECT ...")
```

**Decommission Candidates After Phase 2:**
- Legacy reporting database read replicas
- Complex analytical stored procedures
- Batch export jobs

**Monitoring During Phase 2:**
- `legacy_endpoint_proportion` metric should start declining as consumers migrate
- Data freshness comparison: legacy DB vs Athena results must agree within 5 minutes

---

### Phase 3: Native Events (Weeks 13–20)

**Goal:** Migrate producers from calling the REST API to publishing events natively to EventBridge. Remove reliance on Migration Adapter for new functionality.

**Architecture:**

```
Migrated Services ──→ EventBridge (native) ──→ Platform
Legacy Services ──→ Migration Adapter ──→ EventBridge ──→ Platform
                                                              │
                                             Monolith DB (still writes, being phased out)
```

**Migration Steps:**

1. **Identify producers** sorted by migration complexity (simple event sources first)
2. **Add EventBridge publishing** to each service alongside existing DB writes (micro-dual-write)
3. **Update consumers** of each service to read from SQS/Lambda instead of polling DB
4. **Gradually shift traffic** using weighted routing or feature flags

**Per-Service Migration Checklist:**
- [ ] Event schema defined and registered in EventBridge Schema Registry
- [ ] Producer updated to publish native EventBridge events
- [ ] Consumer Lambda processing events from SQS
- [ ] Monitoring confirms events flowing correctly
- [ ] Legacy DB write for this service disabled
- [ ] Migration Adapter traffic for this event type drops to zero

**Strangler Fig Metric:**
```
legacy_endpoint_proportion (from Migration Adapter metrics):
- Phase 1 entry:  100% legacy
- Phase 2 exit:   70% legacy (analytics migrated)
- Phase 3 mid:    40% legacy
- Phase 3 exit:   5% legacy (only truly legacy systems remaining)
```

---

### Phase 4: Decommission Legacy (Weeks 21–26)

**Goal:** Retire legacy system components after confirming all consumers and producers have migrated.

**Preconditions for Decommissioning:**
- `legacy_endpoint_proportion` < 1% for 4 consecutive weeks
- All consumer dashboards confirm data parity
- Step Functions workflows replace all legacy business process scripts
- AI Query Service handling all ad-hoc analytics requests

**Decommission Steps:**

1. **Remove Migration Adapter routing** — disable the proxy split
2. **Archive legacy database** — snapshot to S3 Glacier for compliance retention (7 years)
3. **Decommission legacy compute** — terminate EC2 instances / ECS services
4. **Delete legacy database** — after compliance retention period confirmed
5. **Remove API Gateway legacy routes** — keep only platform endpoints
6. **Update DNS** — platform API endpoints become canonical

**Cost Impact:**
Before decommission (Phase 3 end):
- Legacy infrastructure: ~£400/month (EC2, RDS, load balancer)
- Platform infrastructure: ~£94/month (10K events/day)

After decommission (Phase 4 complete):
- Legacy infrastructure: £0
- Platform infrastructure: ~£94/month
- **Net saving: ~£400/month**

---

## Risk Register

| Risk | Probability | Impact | Mitigation |
|------|-------------|--------|------------|
| Data inconsistency between legacy and platform | Medium | High | Continuous reconciliation checks in Phase 1–2 |
| Translation errors in Migration Adapter | Low | Medium | Property-based tests on all field mappings; monitor success rate |
| Legacy system consumers not migrated on schedule | Medium | Medium | Feature flags enable gradual cutover without hard deadlines |
| Performance degradation from dual-write overhead | Low | Medium | Migration Adapter is async (fire-and-forget to EventBridge) |
| Rollback complexity after Phase 3 | Low | High | Keep legacy DB writes enabled until Phase 4 gate |
| Compliance concerns about data migration | Medium | High | Legal/compliance sign-off before Phase 4 decommission |

---

## Rollback Strategy

Each phase has a clean rollback:

| Phase | Rollback Action | Time to Rollback |
|-------|-----------------|-----------------|
| Phase 1 | Disable proxy split; all traffic returns to legacy API | < 5 minutes |
| Phase 2 | Re-enable feature flags pointing to legacy DB queries | < 5 minutes per consumer |
| Phase 3 | Re-enable Migration Adapter for regressed producers | < 15 minutes per service |
| Phase 4 | Restore from legacy DB snapshot (compliance copy) | Hours — do not proceed until confident |

---

## Success Metrics

| Metric | Phase 1 | Phase 2 | Phase 3 | Phase 4 |
|--------|---------|---------|---------|---------|
| `legacy_endpoint_proportion` | 100% | 70% | 5% | 0% |
| Analytics queries via Athena | 0% | 80% | 95% | 100% |
| Events published natively | 0% | 10% | 95% | 100% |
| Legacy infrastructure cost | £400 | £400 | £200 | £0 |
| Platform monthly cost | £2 | £50 | £94 | £94 |

---

## References

- **Migration Adapter implementation:** `src/migration/adapter.py`
- **Field mapping configuration:** `src/migration/field_mapping.json`
- **Migration metrics:** `src/migration/adapter.py → emit_metrics()`
- **Architecture comparison:** `docs/comparison/kinesis-vs-sqs.md`
- **Cost analysis at scale:** `docs/cost-analysis.md`
- **Fowler, Martin** — [Strangler Fig Application](https://martinfowler.com/bliki/StranglerFigApplication.html) pattern
