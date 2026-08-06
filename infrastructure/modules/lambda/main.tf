# -----------------------------------------------------------------------------
# Lambda Module - Event Consumer Functions
# Defines Python Lambda functions for each SQS consumer with event source
# mappings, shared dependency layer, and IAM execution role.
# -----------------------------------------------------------------------------

locals {
  function_prefix = "${var.project_name}-${var.environment}"
}

# -----------------------------------------------------------------------------
# IAM Role and Policy for Lambda Execution
# -----------------------------------------------------------------------------

resource "aws_iam_role" "lambda_execution" {
  name = "${local.function_prefix}-lambda-execution-role"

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

  tags = {
    Name = "${local.function_prefix}-lambda-execution-role"
  }
}

resource "aws_iam_role_policy" "lambda_execution_policy" {
  name = "${local.function_prefix}-lambda-execution-policy"
  role = aws_iam_role.lambda_execution.id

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
        Resource = "arn:aws:logs:*:*:log-group:/aws/lambda/${local.function_prefix}-*"
      },
      # SQS - receive and delete messages from source queues
      {
        Sid    = "SQSReceiveDelete"
        Effect = "Allow"
        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:GetQueueAttributes"
        ]
        Resource = values(var.queue_arns)
      },
      # S3 - write event data to the raw bucket
      {
        Sid    = "S3Write"
        Effect = "Allow"
        Action = [
          "s3:PutObject",
          "s3:PutObjectAcl"
        ]
        Resource = [
          var.s3_raw_bucket_arn,
          "${var.s3_raw_bucket_arn}/*"
        ]
      },
      # EventBridge - publish events to the event bus
      {
        Sid    = "EventBridgePutEvents"
        Effect = "Allow"
        Action = [
          "events:PutEvents"
        ]
        Resource = var.event_bus_arn
      }
    ]
  })
}

# -----------------------------------------------------------------------------
# Lambda Layer for Shared Dependencies
# -----------------------------------------------------------------------------

data "archive_file" "layer_placeholder" {
  type        = "zip"
  output_path = "${path.module}/files/layer.zip"

  source {
    content  = "# Shared dependencies layer placeholder"
    filename = "python/shared/__init__.py"
  }
}

resource "aws_lambda_layer_version" "shared_dependencies" {
  layer_name          = "${local.function_prefix}-shared-deps"
  description         = "Shared dependencies: boto3 extensions, common utilities, schema definitions"
  compatible_runtimes = [var.runtime]
  filename            = data.archive_file.layer_placeholder.output_path
  source_code_hash    = data.archive_file.layer_placeholder.output_base64sha256

  lifecycle {
    create_before_destroy = true
  }
}

# -----------------------------------------------------------------------------
# Lambda Functions - One per Consumer (using for_each)
# -----------------------------------------------------------------------------

data "archive_file" "function_placeholder" {
  for_each    = var.consumers
  type        = "zip"
  output_path = "${path.module}/files/${each.key}.zip"

  source {
    content  = "# ${each.key} consumer placeholder"
    filename = "handler.py"
  }
}

resource "aws_lambda_function" "consumer" {
  for_each = var.consumers

  function_name = "${local.function_prefix}-${each.key}-consumer"
  description   = "Event consumer for ${each.key} events"
  role          = aws_iam_role.lambda_execution.arn

  runtime     = var.runtime
  handler     = each.value.handler
  timeout     = var.timeout
  memory_size = var.memory_size

  reserved_concurrent_executions = var.reserved_concurrent_executions

  filename         = data.archive_file.function_placeholder[each.key].output_path
  source_code_hash = data.archive_file.function_placeholder[each.key].output_base64sha256

  layers = [aws_lambda_layer_version.shared_dependencies.arn]

  environment {
    variables = {
      ENVIRONMENT    = var.environment
      PROJECT_NAME   = var.project_name
      EVENT_BUS_ARN  = var.event_bus_arn
      S3_BUCKET_ARN  = var.s3_raw_bucket_arn
      CONSUMER_TYPE  = each.key
    }
  }

  tags = {
    Name     = "${local.function_prefix}-${each.key}-consumer"
    Consumer = each.key
  }
}

# -----------------------------------------------------------------------------
# CloudWatch Log Groups for Lambda Functions
# -----------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "consumer" {
  for_each = var.consumers

  name              = "/aws/lambda/${local.function_prefix}-${each.key}-consumer"
  retention_in_days = 14

  tags = {
    Name     = "${local.function_prefix}-${each.key}-consumer-logs"
    Consumer = each.key
  }
}

# -----------------------------------------------------------------------------
# SQS Event Source Mappings
# -----------------------------------------------------------------------------

resource "aws_lambda_event_source_mapping" "sqs_consumer" {
  for_each = var.consumers

  event_source_arn                   = var.queue_arns[each.key]
  function_name                      = aws_lambda_function.consumer[each.key].arn
  batch_size                         = var.batch_size
  maximum_batching_window_in_seconds = var.maximum_batching_window_in_seconds
  enabled                            = true

  function_response_types = ["ReportBatchItemFailures"]
}
