variable "environment" {
  description = "Deployment environment (dev, demo)"
  type        = string
}

variable "project_name" {
  description = "Project name used for resource naming"
  type        = string
}

variable "raw_bucket_name" {
  description = "Name of the raw events S3 bucket"
  type        = string
}

variable "raw_bucket_arn" {
  description = "ARN of the raw events S3 bucket"
  type        = string
}

variable "processed_bucket_name" {
  description = "Name of the processed data S3 bucket"
  type        = string
}

variable "processed_bucket_arn" {
  description = "ARN of the processed data S3 bucket"
  type        = string
}

variable "query_results_bucket_name" {
  description = "Name of the query results S3 bucket"
  type        = string
}

variable "query_results_bucket_arn" {
  description = "ARN of the query results S3 bucket"
  type        = string
}
