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

variable "authorised_role_arns" {
  description = "List of IAM role ARNs authorised to publish events to the bus"
  type        = list(string)
}

variable "queue_arns" {
  description = "Map of event detail-type to target SQS queue ARN"
  type        = map(string)

  # Expected keys: "order.placed", "payment.processed", "order.shipped", "inventory.updated"
}

variable "tags" {
  description = "Additional tags to apply to resources"
  type        = map(string)
  default     = {}
}
