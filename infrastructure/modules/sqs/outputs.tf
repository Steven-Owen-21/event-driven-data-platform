################################################################################
# SQS Module Outputs
################################################################################

output "queue_arns" {
  description = "Map of event type to main queue ARN"
  value       = { for k, v in aws_sqs_queue.main : k => v.arn }
}

output "queue_urls" {
  description = "Map of event type to main queue URL"
  value       = { for k, v in aws_sqs_queue.main : k => v.url }
}

output "dlq_arns" {
  description = "Map of event type to dead-letter queue ARN"
  value       = { for k, v in aws_sqs_queue.dlq : k => v.arn }
}

output "dlq_urls" {
  description = "Map of event type to dead-letter queue URL"
  value       = { for k, v in aws_sqs_queue.dlq : k => v.url }
}

output "queue_names" {
  description = "Map of event type to main queue name"
  value       = { for k, v in aws_sqs_queue.main : k => v.name }
}

output "dlq_names" {
  description = "Map of event type to dead-letter queue name"
  value       = { for k, v in aws_sqs_queue.dlq : k => v.name }
}

output "alarm_arns" {
  description = "Map of event type to CloudWatch alarm ARN for DLQ"
  value       = { for k, v in aws_cloudwatch_metric_alarm.dlq_messages : k => v.arn }
}
