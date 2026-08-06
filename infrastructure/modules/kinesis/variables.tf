################################################################################
# Kinesis Module Variables
################################################################################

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

variable "stream_name" {
  description = "Name suffix for the Kinesis data stream"
  type        = string
  default     = "order-events"
}

variable "stream_mode" {
  description = "Kinesis stream capacity mode (ON_DEMAND or PROVISIONED)"
  type        = string
  default     = "ON_DEMAND"
}

variable "lambda_runtime" {
  description = "Lambda runtime version for the stream processor"
  type        = string
  default     = "python3.11"
}

variable "lambda_handler" {
  description = "Handler path for the stream processor Lambda"
  type        = string
  default     = "streaming.aggregator.handler"
}

variable "lambda_timeout" {
  description = "Stream processor Lambda timeout in seconds"
  type        = number
  default     = 60
}

variable "lambda_memory_size" {
  description = "Stream processor Lambda memory in MB"
  type        = number
  default     = 256
}

variable "batch_size" {
  description = "Kinesis event source mapping batch size"
  type        = number
  default     = 100
}

variable "maximum_batching_window_in_seconds" {
  description = "Kinesis event source mapping maximum batching window in seconds"
  type        = number
  default     = 10
}

variable "parallelization_factor" {
  description = "Number of batches to process from each shard concurrently"
  type        = number
  default     = 2
}

variable "starting_position" {
  description = "Starting position for Kinesis event source mapping"
  type        = string
  default     = "LATEST"
}

variable "metrics_table_ttl_seconds" {
  description = "TTL for DynamoDB metrics records in seconds (default 24 hours)"
  type        = number
  default     = 86400
}

variable "dynamodb_billing_mode" {
  description = "DynamoDB billing mode (PAY_PER_REQUEST or PROVISIONED)"
  type        = string
  default     = "PAY_PER_REQUEST"
}

variable "lambda_layer_arns" {
  description = "List of Lambda layer ARNs to attach to the stream processor"
  type        = list(string)
  default     = []
}

variable "tags" {
  description = "Additional tags to apply to resources"
  type        = map(string)
  default     = {}
}
