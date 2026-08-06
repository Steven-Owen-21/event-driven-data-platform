# ADR-005: AI Integration Approach

## Status

Accepted

## Context

The platform requires natural language query capability, allowing non-technical users to ask questions like "What was yesterday's total revenue?" and receive answers derived from the data lake. This requires:

1. Understanding the user's intent from natural language
2. Translating the question into a valid Athena SQL query
3. Executing the query against the data lake
4. Summarising results in plain English

The candidate approaches are:

1. **Amazon Bedrock with RAG (Retrieval-Augmented Generation)** — Provide table schemas and example queries as context to a foundation model, which generates SQL on demand.
2. **Fine-tuned model** — Train a custom model on the platform's specific schema and query patterns.
3. **Custom model (self-hosted)** — Deploy an open-source LLM (e.g., CodeLlama) on SageMaker with text-to-SQL fine-tuning.
4. **Rule-based NLP** — Pattern-match natural language to predefined query templates without AI.

## Decision

We will use **Amazon Bedrock (Claude model) with a RAG pattern** for natural language to SQL translation and result summarisation.

## Consequences

### Positive

- **Zero infrastructure:** Bedrock is a fully managed API — no EC2 instances, no SageMaker endpoints, no GPU provisioning. Aligns with our serverless-first architecture and zero-cost-when-idle principle.
- **No training data required:** RAG provides context at inference time (table schemas, column descriptions, example queries). No need to collect and label thousands of question-SQL pairs for fine-tuning.
- **Immediate iteration:** Changes to the data lake schema are reflected immediately by updating the prompt context. Fine-tuned models require retraining (hours/days) after schema changes.
- **Cost-effective at demo scale:** Bedrock charges per token ($0.003/1K input tokens, $0.015/1K output tokens for Claude Haiku). A typical query costs ~$0.005. No idle costs.
- **Strong text-to-SQL capability:** Claude excels at structured output generation (SQL) when provided with schema context. Well-documented for data querying use cases.
- **Error correction:** When generated SQL fails Athena execution, we can feed the error back to Claude for self-correction (retry once). Fine-tuned models don't support this interactive pattern without re-inference.
- **Natural language summarisation:** The same model that generates SQL also summarises results, providing a consistent conversational experience without a second model.
- **Demonstrates modern architecture:** Bedrock RAG is a current best-practice pattern that hiring managers and interviewers recognise as forward-thinking.

### Negative

- **Latency:** Bedrock inference adds 1-3 seconds per query (prompt processing + generation). Not suitable for sub-second response requirements, but acceptable for our analytics query use case.
- **Non-deterministic output:** The same question may generate slightly different SQL across invocations. Mitigated by providing clear examples and enforcing Athena execution validation.
- **Cost at scale:** At 10,000 queries/day, Bedrock costs ~$50/day. For our demo use case (10s of queries), this is negligible.
- **Prompt engineering maintenance:** The RAG prompt (schema context, examples) must be maintained as the data model evolves. This is simpler than model retraining but still requires attention.
- **No offline capability:** Bedrock requires internet connectivity. LocalStack does not emulate Bedrock, so AI features cannot be fully tested locally. Mitigated by mocking Bedrock responses in unit/integration tests.
- **Token limits:** Very complex schemas or many example queries may approach context window limits. Our schema is small (~2KB context), well within Claude's 200K token window.

### Approach Comparison

| Criterion | Bedrock RAG | Fine-tuned Model | Custom Self-hosted | Rule-based NLP |
|-----------|-------------|------------------|-------------------|----------------|
| Infrastructure | None (managed API) | SageMaker endpoint | EC2/SageMaker GPU | Lambda only |
| Setup time | Hours | Days-weeks | Weeks | Days |
| Training data needed | None (examples in prompt) | 1000s of pairs | 1000s of pairs | Query templates |
| Schema change handling | Update prompt (minutes) | Retrain (hours) | Retrain (hours) | Update rules |
| Idle cost | $0 | ~$50/day (endpoint) | ~$100/day (GPU) | $0 |
| Per-query cost | ~$0.005 | ~$0.001 | ~$0.001 | ~$0 |
| Accuracy (text-to-SQL) | High with good context | Very high (if well-trained) | Variable | Limited to templates |
| Flexible questions | Any natural language | Trained patterns | Trained patterns | Predefined only |
| Error self-correction | Yes (retry with error) | No | No | No |
| Demo impressiveness | High | High | Medium | Low |

### Why Not Fine-Tuning?

Fine-tuning would produce more consistent and potentially more accurate SQL for known query patterns. However:

- **No training data exists** — We'd need to generate hundreds of question-SQL pairs before training
- **Schema changes require retraining** — Adding a column means retraining the model (~hours + cost)
- **Endpoint cost** — A SageMaker endpoint runs ~$50-100/day minimum, violating our zero-cost-when-idle principle
- **Overkill for demo scale** — RAG achieves sufficient accuracy for the 8-10 query patterns we'll demonstrate
- **Development time** — Fine-tuning adds weeks to the project timeline for marginal accuracy gains

### RAG Pattern Implementation

```
┌─────────────────────────────────────────────────┐
│                  RAG Prompt                       │
├─────────────────────────────────────────────────┤
│ System: You are a SQL expert for an e-commerce   │
│ analytics platform.                              │
│                                                  │
│ Context (retrieved):                             │
│ - Table schemas (from Glue Data Catalog)         │
│ - Column descriptions and types                  │
│ - Example questions → SQL pairs                  │
│ - Query constraints (100MB scan limit)           │
│                                                  │
│ User question: "What was yesterday's revenue?"   │
│                                                  │
│ Generate a valid Athena SQL query.               │
└─────────────────────────────────────────────────┘
```

### Cost Safety

- **100MB scan limit:** Generated queries are validated against Athena's query plan before execution. Queries exceeding 100MB are rejected, preventing runaway costs.
- **Query logging:** All generated SQL, execution times, and data scanned are logged for audit and cost tracking.
- **No model invocation without user input:** The AI service only runs when explicitly called via the API endpoint — no background costs.

### Testing Strategy

- **Unit tests:** Mock Bedrock responses to verify prompt construction and response parsing
- **Integration tests:** Use canned Bedrock responses to test the full NL → SQL → Execute → Summarise pipeline
- **Property tests:** Verify prompt always contains all table schemas and examples regardless of input question
- **Demo:** Live Bedrock calls during AWS deployment demonstrations
