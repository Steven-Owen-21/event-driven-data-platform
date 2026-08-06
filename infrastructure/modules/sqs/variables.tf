variable "environment" {
  description = "Deployment environment (dev, demo)"
  type        = string

  validation {
    condition     = contains(["dev", "demo"], var.environment)
    error_message = "Environment must be one of: dev, demo."
  }
}

variable "project_name" {
  description = "Project name used for resource naming"
  type        = string
  default     = "ecommerce-analytics"
}

variable "event_bus_arn" {
  description = "ARN of the EventBridge event bus permitted to publish to these queues"
  type        = string
}

variable "sns_topic_arn" {
  description = "ARN of the SNS topic for CloudWatch alarm notifications"
  type        = string
}

variable "queue_names" {
  description = "List of queue names corresponding to event types"
  type        = list(string)
  default     = ["orders", "payments", "shipments", "inventory"]
}

variable "visibility_timeout_seconds" {
  description = "Visibility timeout for main queues in seconds"
  type        = number
  default     = 60
}

variable "message_retention_seconds" {
  description = "Message retention period in seconds (14 days = 1209600)"
  type        = number
  default     = 1209600
}

variable "max_receive_count" {
  description = "Number of receive attempts before message is moved to DLQ"
  type        = number
  default     = 3
}

variable "authorised_role_arns" {
  description = "List of IAM role ARNs authorised to publish messages to the queues"
  type        = list(string)
  default     = []
}

variable "tags" {
  description = "Additional tags to apply to resources"
  type        = map(string)
  default     = {}
}
