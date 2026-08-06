"""Step Functions orchestration task Lambda functions.

This package contains individual Lambda functions invoked as task states
within the order-processing-workflow Step Functions state machine.

Each Lambda:
- Accepts Step Functions state input as the event
- Validates input and performs specific business logic
- Publishes success/failure events to EventBridge for observability
- Returns enriched state for the next step
- Handles errors with retry-compatible responses

Modules:
    validation: ValidateOrder — validates order structure and business rules
    enrichment: EnrichOrder — adds customer tier, category, and region metadata
    payment: CapturePayment — captures payment for the order
    inventory: ReserveInventory — reserves inventory for order items
    notification: SendFulfilmentNotification — sends fulfilment confirmation
"""
