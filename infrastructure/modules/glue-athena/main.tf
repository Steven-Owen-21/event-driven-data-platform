# =============================================================================
# Glue and Athena Module
# Defines Glue database, crawlers for raw and processed S3 prefixes,
# IAM role for crawlers, and Athena workgroup with query cost controls.
# =============================================================================

# -----------------------------------------------------------------------------
# Data Source: Current AWS Account and Region
# -----------------------------------------------------------------------------

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

# -----------------------------------------------------------------------------
# Glue Database
# Central Data Catalog database for all e-commerce analytics tables.
# -----------------------------------------------------------------------------

resource "aws_glue_catalog_database" "ecommerce_analytics" {
  name = "ecommerce_analytics"

  description = "Glue Data Catalog database for e-commerce analytics platform"
}

# -----------------------------------------------------------------------------
# IAM Role for Glue Crawlers
# Provides access to S3 raw and processed buckets and Glue Data Catalog.
# -----------------------------------------------------------------------------

resource "aws_iam_role" "glue_crawler" {
  name = "${var.project_name}-glue-crawler-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Service = "glue.amazonaws.com"
        }
        Action = "sts:AssumeRole"
      }
    ]
  })

  tags = {
    Name    = "${var.project_name}-glue-crawler-${var.environment}"
    Purpose = "Glue crawler execution role"
  }
}

resource "aws_iam_role_policy" "glue_crawler_s3" {
  name = "glue-crawler-s3-access"
  role = aws_iam_role.glue_crawler.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "S3RawBucketAccess"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          var.raw_bucket_arn,
          "${var.raw_bucket_arn}/*"
        ]
      },
      {
        Sid    = "S3ProcessedBucketAccess"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          var.processed_bucket_arn,
          "${var.processed_bucket_arn}/*"
        ]
      }
    ]
  })
}

resource "aws_iam_role_policy" "glue_crawler_catalog" {
  name = "glue-crawler-catalog-access"
  role = aws_iam_role.glue_crawler.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "GlueDataCatalogAccess"
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:CreateTable",
          "glue:UpdateTable",
          "glue:GetTable",
          "glue:GetTables",
          "glue:DeleteTable",
          "glue:BatchDeleteTable",
          "glue:GetPartition",
          "glue:GetPartitions",
          "glue:CreatePartition",
          "glue:UpdatePartition",
          "glue:BatchCreatePartition",
          "glue:BatchGetPartition"
        ]
        Resource = [
          "arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:catalog",
          "arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:database/${aws_glue_catalog_database.ecommerce_analytics.name}",
          "arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:table/${aws_glue_catalog_database.ecommerce_analytics.name}/*"
        ]
      }
    ]
  })
}

resource "aws_iam_role_policy" "glue_crawler_logs" {
  name = "glue-crawler-logs-access"
  role = aws_iam_role.glue_crawler.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "CloudWatchLogsAccess"
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:log-group:/aws-glue/crawlers:*"
      }
    ]
  })
}

# -----------------------------------------------------------------------------
# Glue Crawler: Raw Events
# Scans the raw events S3 bucket to populate the Data Catalog.
# Runs daily at 02:00 UTC.
# -----------------------------------------------------------------------------

resource "aws_glue_crawler" "raw_events" {
  name          = "${var.project_name}-raw-crawler-${var.environment}"
  database_name = aws_glue_catalog_database.ecommerce_analytics.name
  role          = aws_iam_role.glue_crawler.arn
  schedule      = "cron(0 2 * * ? *)"

  s3_target {
    path = "s3://${var.raw_bucket_name}/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
  })

  tags = {
    Name    = "${var.project_name}-raw-crawler-${var.environment}"
    Purpose = "Crawl raw events for Data Catalog"
  }
}

# -----------------------------------------------------------------------------
# Glue Crawler: Processed Data
# Scans the processed S3 bucket (Parquet data) to populate the Data Catalog.
# Runs daily at 02:00 UTC.
# -----------------------------------------------------------------------------

resource "aws_glue_crawler" "processed_data" {
  name          = "${var.project_name}-processed-crawler-${var.environment}"
  database_name = aws_glue_catalog_database.ecommerce_analytics.name
  role          = aws_iam_role.glue_crawler.arn
  schedule      = "cron(0 2 * * ? *)"

  s3_target {
    path = "s3://${var.processed_bucket_name}/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
  })

  tags = {
    Name    = "${var.project_name}-processed-crawler-${var.environment}"
    Purpose = "Crawl processed Parquet data for Data Catalog"
  }
}

# -----------------------------------------------------------------------------
# Athena Workgroup
# Named "analytics" with query result location, 100MB per-query scan limit,
# and enforced workgroup configuration.
# -----------------------------------------------------------------------------

resource "aws_athena_workgroup" "analytics" {
  name = "analytics"

  configuration {
    enforce_workgroup_configuration = true

    result_configuration {
      output_location = "s3://${var.query_results_bucket_name}/athena-results/"
    }

    bytes_scanned_cutoff_per_query = 104857600 # 100 MB
  }

  tags = {
    Name    = "${var.project_name}-athena-analytics-${var.environment}"
    Purpose = "Analytics workgroup with cost controls"
  }
}
