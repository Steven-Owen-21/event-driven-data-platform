# Step Functions: Order Processing Workflow

## Overview

The order-processing-workflow is an AWS Step Functions Standard Workflow that orchestrates the complete order lifecycle. It handles validation, value-based routing (human approval for high-value orders), parallel processing of inventory and payment, per-item enrichment via a Map state, and fulfilment notification — all with comprehensive error handling, retries, and timeouts.

## State Machine Diagram

```mermaid
stateDiagram-v2
    [*] --> ValidateOrder

    ValidateOrder --> CheckOrderValue: Valid
    ValidateOrder --> ErrorHandler: ValidationError

    state "Check Order Value" as CheckOrderValue
    CheckOrderValue --> HumanApproval: total_value > £500
    CheckOrderValue --> ParallelProcessing: total_value <= £500

    state "Human Approval Gate" as HumanApproval
    note right of HumanApproval
        waitForTaskToken pattern
        Timeout: configurable
        Sends token to approval system
    end note
    HumanApproval --> ParallelProcessing: Approved
    HumanApproval --> OrderRejected: Rejected
    HumanApproval --> ErrorHandler: Timeout

    state "Parallel Processing" as ParallelProcessing {
        state "Reserve Inventory" as ReserveInventory
        state "Capture Payment" as CapturePayment
        [*] --> ReserveInventory
        [*] --> CapturePayment
        ReserveInventory --> [*]: Success
        CapturePayment --> [*]: Success
    }
    note right of ParallelProcessing
        Combined timeout: 30 seconds
        Both must succeed to proceed
    end note

    ParallelProcessing --> ProcessLineItems: Both succeed
    ParallelProcessing --> ErrorHandler: Either fails / Timeout

    state "Process Line Items (Map)" as ProcessLineItems {
        state "For Each Item (max concurrency: 5)" as MapIterator
        [*] --> MapIterator
        
        state MapIterator {
            [*] --> EnrichItem
            EnrichItem --> TransformItem
            TransformItem --> [*]
        }
        MapIterator --> [*]
    }

    ProcessLineItems --> SendFulfilmentNotification: All items processed
    ProcessLineItems --> ErrorHandler: Item processing failure

    state "Send Fulfilment Notification" as SendFulfilmentNotification
    SendFulfilmentNotification --> PublishCompletionEvent
    SendFulfilmentNotification --> ErrorHandler: Notification failure

    state "Publish Completion Event" as PublishCompletionEvent
    note right of PublishCompletionEvent
        Publishes order.completed
        to EventBridge
    end note
    PublishCompletionEvent --> WorkflowComplete

    state "Workflow Complete" as WorkflowComplete
    WorkflowComplete --> [*]

    state "Order Rejected" as OrderRejected
    OrderRejected --> PublishRejectionEvent
    state "Publish Rejection Event" as PublishRejectionEvent
    PublishRejectionEvent --> [*]

    state "Error Handler" as ErrorHandler
    note left of ErrorHandler
        Logs full error context
        Publishes workflow.failed event
        Records failure reason
    end note
    ErrorHandler --> PublishFailureEvent
    state "Publish Failure Event" as PublishFailureEvent
    PublishFailureEvent --> [*]
```

## Detailed State Configuration

```mermaid
graph TD
    subgraph "Retry Policy (all task states)"
        RP[Exponential Backoff<br/>Initial: 1s<br/>Rate: 2.0x<br/>Max attempts: 3]
    end

    subgraph "Timeout Configuration"
        T1[Workflow total: 5 minutes]
        T2[Parallel state: 30 seconds]
        T3[Human approval: configurable]
        T4[Individual tasks: 60 seconds]
    end

    subgraph "Error Routing"
        E1[States.TaskFailed → Retry then Catch]
        E2[States.Timeout → ErrorHandler]
        E3[States.Permissions → ErrorHandler]
        E4[CustomError.Validation → ErrorHandler]
    end
```

## State Descriptions

| State | Type | Purpose | Error Handling |
|-------|------|---------|----------------|
| ValidateOrder | Task | Validates order structure and business rules | Retry 3x, then catch → ErrorHandler |
| CheckOrderValue | Choice | Routes based on £500 threshold | N/A (Choice states don't fail) |
| HumanApproval | Task (waitForTaskToken) | Pauses execution awaiting external approval | Timeout → ErrorHandler |
| ReserveInventory | Task (Parallel branch) | Reserves stock in inventory system | Retry 3x, parallel catch on failure |
| CapturePayment | Task (Parallel branch) | Processes payment capture | Retry 3x, parallel catch on failure |
| ProcessLineItems | Map | Iterates order items (max concurrency: 5) | Catch on item failure → ErrorHandler |
| EnrichItem | Task (Map iterator) | Adds category, tier, regional data | Retry 3x within map |
| TransformItem | Task (Map iterator) | Prepares item for fulfilment | Retry 3x within map |
| SendFulfilmentNotification | Task | Notifies fulfilment system | Retry 3x, catch → ErrorHandler |
| PublishCompletionEvent | Task | Publishes order.completed to EventBridge | Retry 3x |
| ErrorHandler | Task | Logs context, records failure | Terminal state |
| PublishFailureEvent | Task | Publishes workflow.failed to EventBridge | Best effort |

## Workflow Selection Rationale

**Standard Workflow** chosen over Express because:
- Execution audit trail required for order processing compliance
- Human approval gate requires long-running execution (minutes to hours)
- At-most-once execution semantics prevent duplicate order processing
- Execution history accessible via AWS Console for debugging

See [ADR-003: Step Functions Workflow Type](adr/003-step-functions-workflow-type.md) for full analysis.

## Daily Analytics Pipeline

A second Step Functions workflow orchestrates the daily analytics batch:

```mermaid
stateDiagram-v2
    [*] --> TriggerGlueCrawlers

    TriggerGlueCrawlers --> WaitForCrawlerCompletion
    
    state "Wait for Crawler Completion" as WaitForCrawlerCompletion
    note right of WaitForCrawlerCompletion
        Polls crawler status
        every 30 seconds
    end note
    WaitForCrawlerCompletion --> ExecuteAthenaQueries: Crawlers complete
    WaitForCrawlerCompletion --> ErrorHandler: Crawler failure / Timeout

    state "Execute Athena Queries" as ExecuteAthenaQueries
    note right of ExecuteAthenaQueries
        Runs named queries:
        - Daily order volume
        - Revenue by category
        - Avg order value trends
        - Fulfilment latency
    end note
    ExecuteAthenaQueries --> StoreResults: Queries complete
    ExecuteAthenaQueries --> ErrorHandler: Query failure

    StoreResults --> SendSummaryNotification
    SendSummaryNotification --> [*]

    state "Error Handler" as ErrorHandler
    ErrorHandler --> [*]
```
