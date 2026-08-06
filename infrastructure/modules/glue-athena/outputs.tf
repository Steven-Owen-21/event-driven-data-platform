################################################################################
# Glue and Athena Module Outputs
################################################################################

output "database_name" {
  description = "Name of the Glue Data Catalog database"
  value       = aws_glue_catalog_database.ecommerce_analytics.name
}

output "database_arn" {
  description = "ARN of the Glue Data Catalog database"
  value       = aws_glue_catalog_database.ecommerce_analytics.arn
}

output "catalog_arn" {
  description = "ARN of the Glue Data Catalog"
  value       = "arn:aws:glue:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:catalog"
}

output "raw_crawler_name" {
  description = "Name of the raw events Glue crawler"
  value       = aws_glue_crawler.raw_events.name
}

output "processed_crawler_name" {
  description = "Name of the processed data Glue crawler"
  value       = aws_glue_crawler.processed_data.name
}

output "athena_workgroup_name" {
  description = "Name of the Athena analytics workgroup"
  value       = aws_athena_workgroup.analytics.name
}

output "athena_workgroup_arn" {
  description = "ARN of the Athena analytics workgroup"
  value       = aws_athena_workgroup.analytics.arn
}

output "crawler_role_arn" {
  description = "ARN of the IAM role used by Glue crawlers"
  value       = aws_iam_role.glue_crawler.arn
}
