################################################################################
# Bedrock AI Module
# Defines: AI Query Service Lambda, API Gateway REST endpoint, and IAM role
# with least-privilege access to Bedrock, Athena, Glue Data Catalog, and S3
# query results for the natural language query service (RAG pattern).
################################################################################

locals {
  function_prefix = "${var.project_name}-${var.environment}"
  function_name   = "${local.function_prefix}-ai-query-service"
  api_name        = "${local.function_prefix}-ai-query-api"
}

################################################################################
# IAM Role for AI Query Service Lambda
################################################################################

resource "aws_iam_role" "ai_query_execution" {
  name = "${local.function_prefix}-ai-query-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "lambda.amazonaws.com"
        }
      }
    ]
  })

  tags = merge(var.tags, {
    Name        = "${local.function_prefix}-ai-query-execution-role"
    Environment = var.environment
  })
}

resource "aws_iam_role_policy" "ai_query_policy" {
  name = "${local.function_prefix}-ai-query-policy"
  role = aws_iam_role.ai_query_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      # CloudWatch Logs - create log groups and write logs
      {
        Sid    = "CloudWatchLogs"
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:*:*:log-group:/aws/lambda/${local.function_name}:*"
      },
      # Bedrock - invoke model for NL-to-SQL translation and summarisation
      {
        Sid    = "BedrockInvokeModel"
        Effect = "Allow"
        Action = [
          "bedrock:InvokeModel"
        ]
        Resource = "arn:aws:bedrock:${var.aws_region}::foundation-model/${var.bedrock_model_id}"
      },
      # Athena - start and manage query executions
      {
        Sid    = "AthenaQueryExecution"
        Effect = "Allow"
        Action = [
          "athena:StartQueryExecution",
          "athena:GetQueryExecution",
          "athena:GetQueryResults",
          "athena:StopQueryExecution"
        ]
        Resource = var.athena_workgroup_arn
      },
      # Glue Data Catalog - read table schemas for RAG context
      {
        Sid    = "GlueDataCatalogRead"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:GetTable",
          "glue:GetTables",
          "glue:GetPartitions"
        ]
        Resource = [
          var.glue_database_arn,
          "${var.glue_database_arn}/*",
          var.glue_catalog_arn
        ]
      },
      # S3 - read/write query results bucket only
      {
        Sid    = "S3QueryResults"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:GetBucketLocation",
          "s3:ListBucket"
        ]
        Resource = [
          var.s3_query_results_bucket_arn,
          "${var.s3_query_results_bucket_arn}/*"
        ]
      }
    ]
  })
}

################################################################################
# AI Query Service Lambda Function
################################################################################

data "archive_file" "ai_query_placeholder" {
  type        = "zip"
  output_path = "${path.module}/files/ai_query_service.zip"

  source {
    content  = "# AI Query Service Lambda placeholder"
    filename = "handler.py"
  }
}

resource "aws_lambda_function" "ai_query_service" {
  function_name = local.function_name
  description   = "AI Query Service - translates natural language questions to Athena SQL via Bedrock RAG pattern"
  role          = aws_iam_role.ai_query_execution.arn

  runtime     = var.runtime
  handler     = var.handler
  timeout     = var.timeout
  memory_size = var.memory_size

  filename         = data.archive_file.ai_query_placeholder.output_path
  source_code_hash = data.archive_file.ai_query_placeholder.output_base64sha256

  environment {
    variables = {
      ENVIRONMENT          = var.environment
      PROJECT_NAME         = var.project_name
      BEDROCK_MODEL_ID     = var.bedrock_model_id
      ATHENA_WORKGROUP     = var.athena_workgroup_name
      ATHENA_DATABASE      = var.glue_database_name
      S3_QUERY_RESULTS     = var.s3_query_results_bucket_name
      MAX_SCAN_BYTES       = var.max_query_scan_bytes
    }
  }

  tags = merge(var.tags, {
    Name        = local.function_name
    Environment = var.environment
    Service     = "ai-query"
  })
}

resource "aws_cloudwatch_log_group" "ai_query_service" {
  name              = "/aws/lambda/${local.function_name}"
  retention_in_days = var.log_retention_days

  tags = merge(var.tags, {
    Name        = "${local.function_name}-logs"
    Environment = var.environment
  })
}

################################################################################
# API Gateway REST API
################################################################################

resource "aws_api_gateway_rest_api" "ai_query" {
  name        = local.api_name
  description = "REST API for AI-powered natural language data queries"

  endpoint_configuration {
    types = ["REGIONAL"]
  }

  tags = merge(var.tags, {
    Name        = local.api_name
    Environment = var.environment
  })
}

# /query resource
resource "aws_api_gateway_resource" "query" {
  rest_api_id = aws_api_gateway_rest_api.ai_query.id
  parent_id   = aws_api_gateway_rest_api.ai_query.root_resource_id
  path_part   = "query"
}

# POST /query method (IAM authorization required)
resource "aws_api_gateway_method" "query_post" {
  rest_api_id   = aws_api_gateway_rest_api.ai_query.id
  resource_id   = aws_api_gateway_resource.query.id
  http_method   = "POST"
  authorization = "AWS_IAM"
}

# Lambda integration
resource "aws_api_gateway_integration" "query_lambda" {
  rest_api_id             = aws_api_gateway_rest_api.ai_query.id
  resource_id             = aws_api_gateway_resource.query.id
  http_method             = aws_api_gateway_method.query_post.http_method
  integration_http_method = "POST"
  type                    = "AWS_PROXY"
  uri                     = aws_lambda_function.ai_query_service.invoke_arn
}

# Lambda permission for API Gateway invocation
resource "aws_lambda_permission" "api_gateway" {
  statement_id  = "AllowAPIGatewayInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.ai_query_service.function_name
  principal     = "apigateway.amazonaws.com"
  source_arn    = "${aws_api_gateway_rest_api.ai_query.execution_arn}/*/*"
}

# API Gateway deployment
resource "aws_api_gateway_deployment" "ai_query" {
  rest_api_id = aws_api_gateway_rest_api.ai_query.id

  depends_on = [
    aws_api_gateway_integration.query_lambda,
  ]

  lifecycle {
    create_before_destroy = true
  }
}

# API Gateway stage
resource "aws_api_gateway_stage" "ai_query" {
  deployment_id = aws_api_gateway_deployment.ai_query.id
  rest_api_id   = aws_api_gateway_rest_api.ai_query.id
  stage_name    = var.environment

  tags = merge(var.tags, {
    Name        = "${local.api_name}-${var.environment}"
    Environment = var.environment
  })
}
