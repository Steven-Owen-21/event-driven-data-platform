output "event_bus_name" {
  description = "Name of the custom EventBridge event bus"
  value       = aws_cloudwatch_event_bus.main.name
}

output "event_bus_arn" {
  description = "ARN of the custom EventBridge event bus"
  value       = aws_cloudwatch_event_bus.main.arn
}

output "rule_arns" {
  description = "Map of rule name to rule ARN for each routing rule"
  value = {
    for key, rule in aws_cloudwatch_event_rule.routes : key => rule.arn
  }
}

output "archive_name" {
  description = "Name of the EventBridge event archive"
  value       = aws_cloudwatch_event_archive.main.name
}

output "schema_registry_name" {
  description = "Name of the EventBridge schema registry"
  value       = aws_schemas_registry.main.name
}

output "schema_registry_arn" {
  description = "ARN of the EventBridge schema registry"
  value       = aws_schemas_registry.main.arn
}
