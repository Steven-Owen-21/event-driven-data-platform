variable "environment" {
  description = "Deployment environment (dev, demo)"
  type        = string
}

variable "project_name" {
  description = "Project name used for resource naming and tagging"
  type        = string
}

variable "queue_arns" {
  description = "Map of consumer name to SQS queue ARN for event source mappings"
  type        = map(string)
  # Expected keys: orders, payments, shipments, inventory
}

variable "s3_raw_bucket_arn" {
  description = "ARN of the S3 raw events bucket for Lambda write access"
  type        = string
}

variable "event_bus_arn" {
  description = "ARN of the EventBridge event bus for publishing events"
  type        = string
}

variable "runtime" {
  description = "Lambda runtime version"
  type        = string
  default     = "python3.11"
}

variable "timeout" {
  description = "Lambda function timeout in seconds"
  type        = number
  default     = 60
}

variable "memory_size" {
  description = "Lambda function memory in MB"
  type        = number
  default     = 256
}

variable "reserved_concurrent_executions" {
  description = "Maximum concurrent executions per Lambda function"
  type        = number
  default     = 10
}

variable "batch_size" {
  description = "SQS event source mapping batch size"
  type        = number
  default     = 10
}

variable "maximum_batching_window_in_seconds" {
  description = "SQS event source mapping maximum batching window"
  type        = number
  default     = 30
}

variable "consumers" {
  description = "Map of consumer configurations. Key is consumer name, value contains handler path."
  type = map(object({
    handler = string
  }))
  default = {
    orders = {
      handler = "consumers.order_consumer.handler"
    }
    payments = {
      handler = "consumers.payment_consumer.handler"
    }
    shipments = {
      handler = "consumers.shipment_consumer.handler"
    }
    inventory = {
      handler = "consumers.inventory_consumer.handler"
    }
  }
}
