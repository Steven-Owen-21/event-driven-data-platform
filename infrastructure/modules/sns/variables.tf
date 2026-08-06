################################################################################
# SNS Module Variables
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

variable "alert_email" {
  description = "Email address for alert subscriptions. Leave empty to skip email subscription."
  type        = string
  default     = ""
}

variable "tags" {
  description = "Additional tags to apply to resources"
  type        = map(string)
  default     = {}
}
