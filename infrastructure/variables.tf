variable "region" {
  description = "AWS region for resource deployment"
  type        = string
  default     = "eu-west-2"
}

variable "environment" {
  description = "Deployment environment (dev, demo)"
  type        = string
  default     = "dev"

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

variable "use_localstack" {
  description = "Toggle LocalStack endpoint configuration for local development"
  type        = bool
  default     = false
}

variable "localstack_endpoint" {
  description = "LocalStack endpoint URL when use_localstack is true"
  type        = string
  default     = "http://localhost:4566"
}

variable "alert_email" {
  description = "Email address for SNS alert subscriptions. Leave empty to skip."
  type        = string
  default     = ""
}
