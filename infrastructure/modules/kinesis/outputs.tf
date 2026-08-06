################################################################################
# Kinesis Module Outputs
################################################################################

output "stream_arn" {
  description = "ARN of the Kinesis data stream"
  value       = aws_kinesis_stream.events.arn
}

output "stream_name" {
  description = "Name of the Kinesis data stream"
  value       = aws_kinesis_stream.events.name
}

output "metrics_table_arn" {
  description = "ARN of the DynamoDB real-time metrics table"
  value       = aws_dynamodb_table.metrics.arn
}

output "metrics_table_name" {
  description = "Name of the DynamoDB real-time metrics table"
  value       = aws_dynamodb_table.metrics.name
}

output "stream_processor_function_arn" {
  description = "ARN of the stream processor Lambda function"
  value       = aws_lambda_function.stream_processor.arn
}

output "stream_processor_function_name" {
  description = "Name of the stream processor Lambda function"
  value       = aws_lambda_function.stream_processor.function_name
}

output "stream_processor_role_arn" {
  description = "ARN of the stream processor Lambda execution role"
  value       = aws_iam_role.stream_processor.arn
}
