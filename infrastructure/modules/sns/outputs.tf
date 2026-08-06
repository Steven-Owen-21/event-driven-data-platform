################################################################################
# SNS Module Outputs
################################################################################

output "platform_alerts_topic_arn" {
  description = "ARN of the platform alerts SNS topic (used for DLQ alarms, pipeline alerts)"
  value       = aws_sns_topic.platform_alerts.arn
}

output "platform_alerts_topic_name" {
  description = "Name of the platform alerts SNS topic"
  value       = aws_sns_topic.platform_alerts.name
}

output "cost_safety_topic_arn" {
  description = "ARN of the cost safety net SNS topic"
  value       = aws_sns_topic.cost_safety_net.arn
}

output "cost_safety_topic_name" {
  description = "Name of the cost safety net SNS topic"
  value       = aws_sns_topic.cost_safety_net.name
}
