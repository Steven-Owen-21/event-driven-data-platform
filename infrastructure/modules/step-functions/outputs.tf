output "order_workflow_arn" {
  description = "ARN of the order processing Step Functions state machine"
  value       = aws_sfn_state_machine.order_processing.arn
}

output "order_workflow_name" {
  description = "Name of the order processing Step Functions state machine"
  value       = aws_sfn_state_machine.order_processing.name
}

output "analytics_workflow_arn" {
  description = "ARN of the daily analytics pipeline Step Functions state machine"
  value       = aws_sfn_state_machine.daily_analytics.arn
}

output "analytics_workflow_name" {
  description = "Name of the daily analytics pipeline Step Functions state machine"
  value       = aws_sfn_state_machine.daily_analytics.name
}

output "execution_role_arn" {
  description = "ARN of the IAM role used by Step Functions state machines"
  value       = aws_iam_role.step_functions_execution.arn
}
