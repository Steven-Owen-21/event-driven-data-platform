output "function_arns" {
  description = "Map of consumer name to Lambda function ARN"
  value       = { for k, v in aws_lambda_function.consumer : k => v.arn }
}

output "function_names" {
  description = "Map of consumer name to Lambda function name"
  value       = { for k, v in aws_lambda_function.consumer : k => v.function_name }
}

output "execution_role_arn" {
  description = "ARN of the Lambda execution IAM role"
  value       = aws_iam_role.lambda_execution.arn
}

output "layer_arn" {
  description = "ARN of the shared dependencies Lambda layer"
  value       = aws_lambda_layer_version.shared_dependencies.arn
}
