variable "environment" {
  description = "Deployment environment (dev, demo)"
  type        = string

  validation {
    condition     = contains(["dev", "demo"], var.environment)
    error_message = "Environment must be one of: dev, demo."
  }
}

variable "project_name" {
  description = "Project name used for resource naming and tagging"
  type        = string
  default     = "ecommerce-analytics"
}

variable "aws_region" {
  description = "AWS region for Bedrock model ARN construction"
  type        = string
  default     = "eu-west-2"
}

variable "bedrock_model_id" {
  description = "Bedrock foundation model identifier for NL-to-SQL translation"
  type        = string
  default     = "anthropic.claude-3-haiku-20240307-v1:0"
}

variable "athena_workgroup_arn" {
  description = "ARN of the Athena workgroup for query execution"
  type        = string
}

variable "athena_workgroup_name" {
  description = "Name of the Athena workgroup for query execution"
  type        = string
}

variable "glue_database_arn" {
  description = "ARN of the Glue database containing table schemas"
  type        = string
}

variable "glue_database_name" {
  description = "Name of the Glue database for Athena queries"
  type        = string
}

variable "glue_catalog_arn" {
  description = "ARN of the Glue Data Catalog"
  type        = string
}

variable "s3_query_results_bucket_arn" {
  description = "ARN of the S3 bucket for Athena query results"
  type        = string
}

variable "s3_query_results_bucket_name" {
  description = "Name of the S3 bucket for Athena query results"
  type        = string
}

variable "runtime" {
  description = "Lambda runtime version"
  type        = string
  default     = "python3.11"
}

variable "handler" {
  description = "Lambda function handler path"
  type        = string
  default     = "ai_query.service.handler"
}

variable "timeout" {
  description = "Lambda function timeout in seconds"
  type        = number
  default     = 120
}

variable "memory_size" {
  description = "Lambda function memory in MB"
  type        = number
  default     = 512
}

variable "log_retention_days" {
  description = "CloudWatch log retention period in days"
  type        = number
  default     = 14
}

variable "max_query_scan_bytes" {
  description = "Maximum Athena query scan limit in bytes (100MB default)"
  type        = string
  default     = "104857600"
}

variable "tags" {
  description = "Additional tags to apply to resources"
  type        = map(string)
  default     = {}
}
