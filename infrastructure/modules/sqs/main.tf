################################################################################
# SQS Module - Queues, DLQs, Alarms, and Policies
#
# Creates a set of SQS standard queues for event processing with:
# - Main queue per event type with configurable visibility timeout and retention
# - Dead-letter queue per main queue with maxReceiveCount redrive policy
# - CloudWatch alarm on each DLQ when messages are visible
# - Queue policy restricting publishing to EventBridge and authorised IAM roles
################################################################################

locals {
  queue_set = toset(var.queue_names)
}

# ------------------------------------------------------------------------------
# Dead-Letter Queues
# ------------------------------------------------------------------------------

resource "aws_sqs_queue" "dlq" {
  for_each = local.queue_set

  name                      = "${var.project_name}-${each.value}-dlq-${var.environment}"
  message_retention_seconds = var.message_retention_seconds
  sqs_managed_sse_enabled   = true

  tags = merge(var.tags, {
    Name        = "${var.project_name}-${each.value}-dlq-${var.environment}"
    Environment = var.environment
    QueueType   = "dlq"
    EventType   = each.value
  })
}

# ------------------------------------------------------------------------------
# Main Processing Queues
# ------------------------------------------------------------------------------

resource "aws_sqs_queue" "main" {
  for_each = local.queue_set

  name                       = "${var.project_name}-${each.value}-${var.environment}"
  visibility_timeout_seconds = var.visibility_timeout_seconds
  message_retention_seconds  = var.message_retention_seconds
  sqs_managed_sse_enabled    = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq[each.value].arn
    maxReceiveCount     = var.max_receive_count
  })

  tags = merge(var.tags, {
    Name        = "${var.project_name}-${each.value}-${var.environment}"
    Environment = var.environment
    QueueType   = "main"
    EventType   = each.value
  })
}

# ------------------------------------------------------------------------------
# Queue Policies - Restrict publishing to EventBridge and authorised IAM roles
# ------------------------------------------------------------------------------

data "aws_iam_policy_document" "queue_policy" {
  for_each = local.queue_set

  statement {
    sid    = "AllowEventBridgePublish"
    effect = "Allow"

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }

    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.main[each.value].arn]

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [var.event_bus_arn]
    }
  }

  dynamic "statement" {
    for_each = length(var.authorised_role_arns) > 0 ? [1] : []

    content {
      sid    = "AllowAuthorisedRolesPublish"
      effect = "Allow"

      principals {
        type        = "AWS"
        identifiers = var.authorised_role_arns
      }

      actions = [
        "sqs:SendMessage",
        "sqs:GetQueueAttributes",
        "sqs:GetQueueUrl"
      ]

      resources = [aws_sqs_queue.main[each.value].arn]
    }
  }
}

resource "aws_sqs_queue_policy" "main" {
  for_each = local.queue_set

  queue_url = aws_sqs_queue.main[each.value].url
  policy    = data.aws_iam_policy_document.queue_policy[each.value].json
}

# ------------------------------------------------------------------------------
# CloudWatch Alarms - DLQ message count > 0
# ------------------------------------------------------------------------------

resource "aws_cloudwatch_metric_alarm" "dlq_messages" {
  for_each = local.queue_set

  alarm_name          = "${var.project_name}-${each.value}-dlq-messages-${var.environment}"
  alarm_description   = "Alarm when messages appear in the ${each.value} dead-letter queue"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "ApproximateNumberOfMessagesVisible"
  namespace           = "AWS/SQS"
  period              = 60
  statistic           = "Sum"
  threshold           = 0
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = aws_sqs_queue.dlq[each.value].name
  }

  alarm_actions = [var.sns_topic_arn]
  ok_actions    = [var.sns_topic_arn]

  tags = merge(var.tags, {
    Name        = "${var.project_name}-${each.value}-dlq-alarm-${var.environment}"
    Environment = var.environment
    EventType   = each.value
  })
}
