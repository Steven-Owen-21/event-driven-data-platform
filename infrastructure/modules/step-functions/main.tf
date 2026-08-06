# Step Functions Module - State Machines and IAM Roles
# Defines order-processing-workflow and daily-analytics-pipeline

locals {
  name_prefix = "${var.project_name}-${var.environment}"
}

# -----------------------------------------------------------------------------
# IAM Role for Step Functions Execution
# -----------------------------------------------------------------------------

resource "aws_iam_role" "step_functions_execution" {
  name = "${local.name_prefix}-sfn-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Service = "states.amazonaws.com"
        }
        Action = "sts:AssumeRole"
      }
    ]
  })

  tags = {
    Environment = var.environment
    Project     = var.project_name
    ManagedBy   = "terraform"
  }
}

resource "aws_iam_role_policy" "step_functions_lambda" {
  name = "${local.name_prefix}-sfn-lambda-policy"
  role = aws_iam_role.step_functions_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = values(var.lambda_arns)
      }
    ]
  })
}

resource "aws_iam_role_policy" "step_functions_eventbridge" {
  name = "${local.name_prefix}-sfn-eventbridge-policy"
  role = aws_iam_role.step_functions_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["events:PutEvents"]
        Resource = [var.event_bus_arn]
      }
    ]
  })
}

resource "aws_iam_role_policy" "step_functions_s3" {
  name = "${local.name_prefix}-sfn-s3-policy"
  role = aws_iam_role.step_functions_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:ListBucket"
        ]
        Resource = var.s3_bucket_arns
      }
    ]
  })
}

resource "aws_iam_role_policy" "step_functions_glue" {
  name = "${local.name_prefix}-sfn-glue-policy"
  role = aws_iam_role.step_functions_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "glue:StartCrawler",
          "glue:GetCrawler",
          "glue:GetCrawlerMetrics"
        ]
        Resource = var.glue_crawler_arns
      }
    ]
  })
}

resource "aws_iam_role_policy" "step_functions_athena" {
  name = "${local.name_prefix}-sfn-athena-policy"
  role = aws_iam_role.step_functions_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "athena:StartQueryExecution",
          "athena:GetQueryExecution",
          "athena:GetQueryResults"
        ]
        Resource = var.athena_workgroup_arns
      }
    ]
  })
}

# -----------------------------------------------------------------------------
# Order Processing State Machine (Standard Workflow, 5-min timeout)
# -----------------------------------------------------------------------------

resource "aws_sfn_state_machine" "order_processing" {
  name     = "${local.name_prefix}-order-processing-workflow"
  role_arn = aws_iam_role.step_functions_execution.arn
  type     = "STANDARD"

  definition = file("${path.module}/definitions/order_processing.asl.json")

  tags = {
    Environment = var.environment
    Project     = var.project_name
    ManagedBy   = "terraform"
    Workflow     = "order-processing"
  }
}

# -----------------------------------------------------------------------------
# Daily Analytics Pipeline State Machine (Standard Workflow)
# -----------------------------------------------------------------------------

resource "aws_sfn_state_machine" "daily_analytics" {
  name     = "${local.name_prefix}-daily-analytics-pipeline"
  role_arn = aws_iam_role.step_functions_execution.arn
  type     = "STANDARD"

  definition = file("${path.module}/definitions/daily_analytics.asl.json")

  tags = {
    Environment = var.environment
    Project     = var.project_name
    ManagedBy   = "terraform"
    Workflow     = "daily-analytics"
  }
}
