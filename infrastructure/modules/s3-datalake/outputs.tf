output "raw_bucket_name" {
  description = "Name of the raw events S3 bucket"
  value       = aws_s3_bucket.raw_events.id
}

output "raw_bucket_arn" {
  description = "ARN of the raw events S3 bucket"
  value       = aws_s3_bucket.raw_events.arn
}

output "processed_bucket_name" {
  description = "Name of the processed data S3 bucket"
  value       = aws_s3_bucket.processed_data.id
}

output "processed_bucket_arn" {
  description = "ARN of the processed data S3 bucket"
  value       = aws_s3_bucket.processed_data.arn
}

output "query_results_bucket_name" {
  description = "Name of the query results S3 bucket"
  value       = aws_s3_bucket.query_results.id
}

output "query_results_bucket_arn" {
  description = "ARN of the query results S3 bucket"
  value       = aws_s3_bucket.query_results.arn
}
