# =============================================================================
# Platform Outputs
# =============================================================================
# Exposes key resource identifiers for the demo workflow, scripts, and
# operational use. Grouped by module for clarity.
# =============================================================================

# -----------------------------------------------------------------------------
# SNS Notifications
# -----------------------------------------------------------------------------

output "sns_alerts_topic_arn" {
  description = "ARN of the SNS topic for platform operational alerts"
  value       = module.sns.platform_alerts_topic_arn
}

output "sns_cost_safety_topic_arn" {
  description = "ARN of the SNS topic for demo cost safety net alerts"
  value       = module.sns.cost_safety_topic_arn
}

# -----------------------------------------------------------------------------
# EventBridge
# -----------------------------------------------------------------------------

output "event_bus_arn" {
  description = "ARN of the EventBridge custom event bus"
  value       = module.eventbridge.event_bus_arn
}

output "event_bus_name" {
  description = "Name of the EventBridge custom event bus"
  value       = module.eventbridge.event_bus_name
}

# -----------------------------------------------------------------------------
# SQS Queues
# -----------------------------------------------------------------------------

output "queue_arns" {
  description = "Map of event type to main SQS queue ARN"
  value       = module.sqs.queue_arns
}

output "dlq_arns" {
  description = "Map of event type to dead-letter queue ARN"
  value       = module.sqs.dlq_arns
}

# -----------------------------------------------------------------------------
# S3 Data Lake
# -----------------------------------------------------------------------------

output "raw_bucket_name" {
  description = "Name of the raw events S3 bucket"
  value       = module.s3_datalake.raw_bucket_name
}

output "processed_bucket_name" {
  description = "Name of the processed data S3 bucket"
  value       = module.s3_datalake.processed_bucket_name
}

output "query_results_bucket_name" {
  description = "Name of the query results S3 bucket"
  value       = module.s3_datalake.query_results_bucket_name
}

# -----------------------------------------------------------------------------
# Lambda Consumers
# -----------------------------------------------------------------------------

output "lambda_function_arns" {
  description = "Map of consumer name to Lambda function ARN"
  value       = module.lambda.function_arns
}

# -----------------------------------------------------------------------------
# Step Functions
# -----------------------------------------------------------------------------

output "order_workflow_arn" {
  description = "ARN of the order processing Step Functions state machine"
  value       = module.step_functions.order_workflow_arn
}

output "analytics_workflow_arn" {
  description = "ARN of the daily analytics pipeline Step Functions state machine"
  value       = module.step_functions.analytics_workflow_arn
}

# -----------------------------------------------------------------------------
# Kinesis Streaming
# -----------------------------------------------------------------------------

output "kinesis_stream_arn" {
  description = "ARN of the Kinesis data stream"
  value       = module.kinesis.stream_arn
}

output "metrics_table_name" {
  description = "Name of the DynamoDB real-time metrics table"
  value       = module.kinesis.metrics_table_name
}

# -----------------------------------------------------------------------------
# Glue and Athena
# -----------------------------------------------------------------------------

output "glue_database_name" {
  description = "Name of the Glue Data Catalog database"
  value       = module.glue_athena.database_name
}

output "athena_workgroup_name" {
  description = "Name of the Athena analytics workgroup"
  value       = module.glue_athena.athena_workgroup_name
}

# -----------------------------------------------------------------------------
# Bedrock AI Query Service
# -----------------------------------------------------------------------------

output "api_gateway_endpoint" {
  description = "API Gateway endpoint URL for the AI query service"
  value       = module.bedrock_ai.api_gateway_invoke_url
}
