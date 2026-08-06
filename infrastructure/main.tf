# =============================================================================
# Event-Driven Data Platform - Main Infrastructure Configuration
# =============================================================================
# This file wires together all infrastructure modules for the e-commerce
# analytics platform. Modules are deployed in dependency order:
#   1. SNS (notification foundation - needed by SQS alarms)
#   2. S3 Data Lake (storage foundation)
#   3. SQS (message queues and DLQs - depends on SNS topic ARN)
#   4. EventBridge (event bus and routing - depends on SQS queue ARNs)
#   5. Lambda (compute and event consumers - depends on SQS, S3, EventBridge)
#   6. Step Functions (workflow orchestration - depends on Lambda, EventBridge)
#   7. Kinesis (real-time streaming - depends on Lambda layer)
#   8. Glue/Athena (analytics - depends on S3)
#   9. Bedrock AI (natural language queries - depends on Glue/Athena, S3)
# =============================================================================

data "aws_caller_identity" "current" {}

locals {
  common_tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "terraform"
  }

  # Account root ARN for EventBridge bus policy. Allows all roles in the
  # account to publish events (Lambda execution roles get fine-grained
  # access via their own IAM policies).
  account_root_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"

  # Compute event bus ARN for SQS policies without creating a module dependency.
  # The bus name follows the pattern: {project_name}-{environment}
  event_bus_arn_pattern = "arn:aws:events:${var.region}:*:event-bus/${var.project_name}-${var.environment}"
}

# =============================================================================
# Layer 1: SNS Notifications (foundation - no dependencies)
# =============================================================================

module "sns" {
  source = "./modules/sns"

  environment  = var.environment
  project_name = var.project_name
  alert_email  = var.alert_email
  tags         = local.common_tags
}

# =============================================================================
# Layer 2: S3 Data Lake (storage foundation - no dependencies)
# =============================================================================

module "s3_datalake" {
  source = "./modules/s3-datalake"

  environment  = var.environment
  project_name = var.project_name
}

# =============================================================================
# Layer 3: SQS Queues and EventBridge
# These modules have a bidirectional data dependency: EventBridge routes events
# to SQS queues (needs queue ARNs), and SQS queue policies restrict publishing
# to the EventBridge service principal (needs bus ARN). We resolve this by
# computing the event bus ARN for SQS using a local value based on known naming,
# while EventBridge receives actual SQS queue ARNs from module outputs.
# Terraform creates SQS resources first, then EventBridge (bus + rules + targets).
# =============================================================================

module "sqs" {
  source = "./modules/sqs"

  environment   = var.environment
  project_name  = var.project_name
  event_bus_arn = local.event_bus_arn_pattern
  sns_topic_arn = module.sns.platform_alerts_topic_arn
  tags          = local.common_tags
}

module "eventbridge" {
  source = "./modules/eventbridge"

  environment          = var.environment
  project_name         = var.project_name
  authorised_role_arns = [local.account_root_arn]
  tags                 = local.common_tags

  queue_arns = {
    "order.placed"      = module.sqs.queue_arns["orders"]
    "payment.processed" = module.sqs.queue_arns["payments"]
    "order.shipped"     = module.sqs.queue_arns["shipments"]
    "inventory.updated" = module.sqs.queue_arns["inventory"]
  }
}

# =============================================================================
# Layer 4: Lambda Consumers (depends on SQS, S3, EventBridge)
# Lambda functions get access to EventBridge and SQS via their execution role
# IAM policies, not via resource-based policies on the bus/queues.
# =============================================================================

module "lambda" {
  source = "./modules/lambda"

  environment       = var.environment
  project_name      = var.project_name
  event_bus_arn     = module.eventbridge.event_bus_arn
  s3_raw_bucket_arn = module.s3_datalake.raw_bucket_arn
  queue_arns        = module.sqs.queue_arns
}

# =============================================================================
# Layer 5: Step Functions (depends on Lambda, EventBridge)
# =============================================================================

module "step_functions" {
  source = "./modules/step-functions"

  environment   = var.environment
  project_name  = var.project_name
  event_bus_arn = module.eventbridge.event_bus_arn
  lambda_arns   = module.lambda.function_arns
}

# =============================================================================
# Layer 6: Kinesis Real-Time Streaming (depends on Lambda layer)
# =============================================================================

module "kinesis" {
  source = "./modules/kinesis"

  environment       = var.environment
  project_name      = var.project_name
  lambda_layer_arns = [module.lambda.layer_arn]
  tags              = local.common_tags
}

# =============================================================================
# Layer 7: Glue and Athena Analytics (depends on S3)
# =============================================================================

module "glue_athena" {
  source = "./modules/glue-athena"

  environment               = var.environment
  project_name              = var.project_name
  raw_bucket_name           = module.s3_datalake.raw_bucket_name
  raw_bucket_arn            = module.s3_datalake.raw_bucket_arn
  processed_bucket_name     = module.s3_datalake.processed_bucket_name
  processed_bucket_arn      = module.s3_datalake.processed_bucket_arn
  query_results_bucket_name = module.s3_datalake.query_results_bucket_name
  query_results_bucket_arn  = module.s3_datalake.query_results_bucket_arn
}

# =============================================================================
# Layer 8: Bedrock AI Query Service (depends on Glue/Athena, S3)
# =============================================================================

module "bedrock_ai" {
  source = "./modules/bedrock-ai"

  environment                  = var.environment
  project_name                 = var.project_name
  aws_region                   = var.region
  athena_workgroup_arn         = module.glue_athena.athena_workgroup_arn
  athena_workgroup_name        = module.glue_athena.athena_workgroup_name
  glue_database_arn            = module.glue_athena.database_arn
  glue_database_name           = module.glue_athena.database_name
  glue_catalog_arn             = module.glue_athena.catalog_arn
  s3_query_results_bucket_arn  = module.s3_datalake.query_results_bucket_arn
  s3_query_results_bucket_name = module.s3_datalake.query_results_bucket_name
  tags                         = local.common_tags
}
