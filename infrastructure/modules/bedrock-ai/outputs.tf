output "lambda_function_arn" {
  description = "ARN of the AI Query Service Lambda function"
  value       = aws_lambda_function.ai_query_service.arn
}

output "lambda_function_name" {
  description = "Name of the AI Query Service Lambda function"
  value       = aws_lambda_function.ai_query_service.function_name
}

output "execution_role_arn" {
  description = "ARN of the AI Query Service Lambda execution IAM role"
  value       = aws_iam_role.ai_query_execution.arn
}

output "api_gateway_id" {
  description = "ID of the API Gateway REST API"
  value       = aws_api_gateway_rest_api.ai_query.id
}

output "api_gateway_invoke_url" {
  description = "Invoke URL of the API Gateway stage (POST /query)"
  value       = "${aws_api_gateway_stage.ai_query.invoke_url}/query"
}

output "api_gateway_execution_arn" {
  description = "Execution ARN of the API Gateway REST API"
  value       = aws_api_gateway_rest_api.ai_query.execution_arn
}
