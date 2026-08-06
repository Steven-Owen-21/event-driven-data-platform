################################################################################
# EventBridge Module
# Defines: custom event bus, resource policy, routing rules, schema registry,
# and 30-day event archive for the ecommerce analytics platform.
################################################################################

locals {
  bus_name = "${var.project_name}-${var.environment}"

  # Detail-type to target queue mapping for routing rules
  event_rules = {
    "order-placed" = {
      detail_type = "order.placed"
      description = "Routes order.placed events to the orders SQS queue"
    }
    "payment-processed" = {
      detail_type = "payment.processed"
      description = "Routes payment.processed events to the payments SQS queue"
    }
    "order-shipped" = {
      detail_type = "order.shipped"
      description = "Routes order.shipped events to the shipments SQS queue"
    }
    "inventory-updated" = {
      detail_type = "inventory.updated"
      description = "Routes inventory.updated events to the inventory SQS queue"
    }
  }
}

################################################################################
# Custom Event Bus
################################################################################

resource "aws_cloudwatch_event_bus" "main" {
  name = local.bus_name

  tags = merge(var.tags, {
    Name        = local.bus_name
    Environment = var.environment
  })
}

################################################################################
# Resource Policy - restrict publishing to authorised IAM roles
################################################################################

data "aws_iam_policy_document" "event_bus_policy" {
  statement {
    sid    = "AllowAuthorisedRolesToPublish"
    effect = "Allow"

    principals {
      type        = "AWS"
      identifiers = var.authorised_role_arns
    }

    actions = [
      "events:PutEvents",
    ]

    resources = [
      aws_cloudwatch_event_bus.main.arn,
    ]
  }
}

resource "aws_cloudwatch_event_bus_policy" "main" {
  policy         = data.aws_iam_policy_document.event_bus_policy.json
  event_bus_name = aws_cloudwatch_event_bus.main.name
}

################################################################################
# EventBridge Rules - route events by detail-type to SQS targets
################################################################################

resource "aws_cloudwatch_event_rule" "routes" {
  for_each = local.event_rules

  name           = "${local.bus_name}-${each.key}"
  description    = each.value.description
  event_bus_name = aws_cloudwatch_event_bus.main.name

  event_pattern = jsonencode({
    "detail-type" = [each.value.detail_type]
  })

  tags = merge(var.tags, {
    Name        = "${local.bus_name}-${each.key}"
    Environment = var.environment
  })
}

resource "aws_cloudwatch_event_target" "sqs_targets" {
  for_each = local.event_rules

  rule           = aws_cloudwatch_event_rule.routes[each.key].name
  event_bus_name = aws_cloudwatch_event_bus.main.name
  target_id      = "${each.key}-sqs-target"
  arn            = var.queue_arns[each.value.detail_type]
}

################################################################################
# Schema Registry
################################################################################

resource "aws_schemas_registry" "main" {
  name        = local.bus_name
  description = "Schema registry for ${var.project_name} domain events"

  tags = merge(var.tags, {
    Name        = local.bus_name
    Environment = var.environment
  })
}

################################################################################
# Event Archive - 30-day retention for replay capability
################################################################################

resource "aws_cloudwatch_event_archive" "main" {
  name             = "${local.bus_name}-archive"
  description      = "30-day event archive for ${var.project_name} replay capability"
  event_source_arn = aws_cloudwatch_event_bus.main.arn
  retention_days   = 30

  event_pattern = jsonencode({
    "detail-type" = [for rule in local.event_rules : rule.detail_type]
  })
}
