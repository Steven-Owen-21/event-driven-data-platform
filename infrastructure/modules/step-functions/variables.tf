variable "environment" {
  description = "Deployment environment (dev, demo)"
  type        = string
}

variable "project_name" {
  description = "Project name used for resource naming and tagging"
  type        = string
}

variable "lambda_arns" {
  description = "Map of task name to Lambda ARN for Step Functions task states"
  type        = map(string)
}

variable "event_bus_arn" {
  description = "ARN of the EventBridge event bus for publishing workflow events"
  type        = string
}

variable "s3_bucket_arns" {
  description = "List of S3 bucket ARNs (including /*) that Step Functions workflows can access"
  type        = list(string)
}

variable "glue_crawler_arns" {
  description = "List of Glue crawler ARNs that Step Functions workflows can start"
  type        = list(string)
}

variable "athena_workgroup_arns" {
  description = "List of Athena workgroup ARNs that Step Functions workflows can execute queries against"
  type        = list(string)
}
