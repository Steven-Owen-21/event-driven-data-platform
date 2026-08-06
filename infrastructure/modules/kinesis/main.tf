################################################################################
# Kinesis Module - Data Stream, Lambda Consumer, and DynamoDB Metrics Table
#
# Creates:
# - Kinesis Data Stream with on-demand capacity mode
# - Lambda consumer function with Kinesis event source mapping
#   (batch size 100, batching window 10s, parallelisation factor 2)
# - DynamoDB table for real-time aggregated metrics with 24h TTL
# - IAM role with least-privilege permissions for the stream processor
################################################################################

locals {
  function_prefix = "${var.project_name}-${var.environment}"
  stream_name     = "${var.project_name}-${var.stream_name}-${var.environment}"
  table_name      = "${var.project_name}-realtime-metrics-${var.environment}"
}

# ------------------------------------------------------------------------------
# Kinesis Data Stream (On-Demand)
# ------------------------------------------------------------------------------

resource "aws_kinesis_stream" "events" {
  name = local.stream_name

  stream_mode_details {
    stream_mode = var.stream_mode
  }

  retention_period = 24

  encryption_type = "KMS"
  kms_key_id      = "alias/aws/kinesis"

  tags = merge(var.tags, {
    Name        = local.stream_name
    Environment = var.environment
  })
}

# ------------------------------------------------------------------------------
# DynamoDB Table - Real-Time Metrics with TTL
# ------------------------------------------------------------------------------

resource "aws_dynamodb_table" "metrics" {
  name         = local.table_name
  billing_mode = var.dynamodb_billing_mode
  hash_key     = "window_key"
  range_key    = "metric_type"

  attribute {
    name = "window_key"
    type = "S"
  }

  attribute {
    name = "metric_type"
    type = "S"
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  server_side_encryption {
    enabled = true
  }

  point_in_time_recovery {
    enabled = true
  }

  tags = merge(var.tags, {
    Name        = local.table_name
    Environment = var.environment
  })
}

# ------------------------------------------------------------------------------
# IAM Role and Policy for Stream Processor Lambda
# ------------------------------------------------------------------------------

resource "aws_iam_role" "stream_processor" {
  name = "${local.function_prefix}-stream-processor-role"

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
    Name        = "${local.function_prefix}-stream-processor-role"
    Environment = var.environment
  })
}

resource "aws_iam_role_policy" "stream_processor_policy" {
  name = "${local.function_prefix}-stream-processor-policy"
  role = aws_iam_role.stream_processor.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      # CloudWatch Logs
      {
        Sid    = "CloudWatchLogs"
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:*:*:log-group:/aws/lambda/${local.function_prefix}-stream-processor*"
      },
      # Kinesis - read from the data stream
      {
        Sid    = "KinesisRead"
        Effect = "Allow"
        Action = [
          "kinesis:GetRecords",
          "kinesis:GetShardIterator",
          "kinesis:DescribeStream",
          "kinesis:DescribeStreamSummary",
          "kinesis:ListShards",
          "kinesis:ListStreams",
          "kinesis:SubscribeToShard"
        ]
        Resource = aws_kinesis_stream.events.arn
      },
      # DynamoDB - write aggregated metrics
      {
        Sid    = "DynamoDBWrite"
        Effect = "Allow"
        Action = [
          "dynamodb:PutItem",
          "dynamodb:UpdateItem",
          "dynamodb:BatchWriteItem",
          "dynamodb:GetItem",
          "dynamodb:Query"
        ]
        Resource = aws_dynamodb_table.metrics.arn
      }
    ]
  })
}

# ------------------------------------------------------------------------------
# Lambda Function - Stream Processor
# ------------------------------------------------------------------------------

data "archive_file" "stream_processor_placeholder" {
  type        = "zip"
  output_path = "${path.module}/files/stream_processor.zip"

  source {
    content  = "# Stream processor placeholder"
    filename = "handler.py"
  }
}

resource "aws_lambda_function" "stream_processor" {
  function_name = "${local.function_prefix}-stream-processor"
  description   = "Kinesis stream processor for real-time event aggregation"
  role          = aws_iam_role.stream_processor.arn

  runtime     = var.lambda_runtime
  handler     = var.lambda_handler
  timeout     = var.lambda_timeout
  memory_size = var.lambda_memory_size

  filename         = data.archive_file.stream_processor_placeholder.output_path
  source_code_hash = data.archive_file.stream_processor_placeholder.output_base64sha256

  layers = var.lambda_layer_arns

  environment {
    variables = {
      ENVIRONMENT      = var.environment
      PROJECT_NAME     = var.project_name
      METRICS_TABLE    = aws_dynamodb_table.metrics.name
      STREAM_NAME      = aws_kinesis_stream.events.name
      TTL_SECONDS      = tostring(var.metrics_table_ttl_seconds)
    }
  }

  tags = merge(var.tags, {
    Name        = "${local.function_prefix}-stream-processor"
    Environment = var.environment
  })
}

# ------------------------------------------------------------------------------
# CloudWatch Log Group for Stream Processor
# ------------------------------------------------------------------------------

resource "aws_cloudwatch_log_group" "stream_processor" {
  name              = "/aws/lambda/${local.function_prefix}-stream-processor"
  retention_in_days = 14

  tags = merge(var.tags, {
    Name        = "${local.function_prefix}-stream-processor-logs"
    Environment = var.environment
  })
}

# ------------------------------------------------------------------------------
# Kinesis Event Source Mapping
# ------------------------------------------------------------------------------

resource "aws_lambda_event_source_mapping" "kinesis_consumer" {
  event_source_arn  = aws_kinesis_stream.events.arn
  function_name     = aws_lambda_function.stream_processor.arn
  starting_position = var.starting_position
  enabled           = true

  batch_size                         = var.batch_size
  maximum_batching_window_in_seconds = var.maximum_batching_window_in_seconds
  parallelization_factor             = var.parallelization_factor

  # On failure, continue processing - poisoned records are logged and skipped
  bisect_batch_on_function_error = true
  maximum_retry_attempts         = 3
}
