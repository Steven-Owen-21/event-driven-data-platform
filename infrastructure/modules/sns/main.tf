################################################################################
# SNS Module - Notification Topics and Subscriptions
#
# Provides notification infrastructure for:
# - DLQ alarm alerts (CloudWatch alarms trigger when messages appear in DLQs)
# - Pipeline operational alerts (Step Functions failures, processing errors)
# - Demo cost safety net (4-hour deployment warning)
################################################################################

# ------------------------------------------------------------------------------
# SNS Topic: Platform Alerts
# Central notification topic for all platform operational alerts including
# DLQ alarms, pipeline failures, and cost safety net warnings.
# ------------------------------------------------------------------------------

resource "aws_sns_topic" "platform_alerts" {
  name              = "${var.project_name}-alerts-${var.environment}"
  kms_master_key_id = "alias/aws/sns"

  tags = merge(var.tags, {
    Name        = "${var.project_name}-alerts-${var.environment}"
    Environment = var.environment
    Purpose     = "Platform operational alerts"
  })
}

# ------------------------------------------------------------------------------
# SNS Topic Policy
# Allows CloudWatch alarms and EventBridge to publish to this topic.
# ------------------------------------------------------------------------------

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

data "aws_iam_policy_document" "topic_policy" {
  statement {
    sid    = "AllowCloudWatchAlarms"
    effect = "Allow"

    principals {
      type        = "Service"
      identifiers = ["cloudwatch.amazonaws.com"]
    }

    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.platform_alerts.arn]

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }

  statement {
    sid    = "AllowEventBridgePublish"
    effect = "Allow"

    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }

    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.platform_alerts.arn]
  }

  statement {
    sid    = "AllowAccountPublish"
    effect = "Allow"

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
    }

    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.platform_alerts.arn]
  }
}

resource "aws_sns_topic_policy" "platform_alerts" {
  arn    = aws_sns_topic.platform_alerts.arn
  policy = data.aws_iam_policy_document.topic_policy.json
}

# ------------------------------------------------------------------------------
# SNS Subscriptions: Email (optional, for demo/ops)
# Subscribes an email address to receive alerts if provided.
# ------------------------------------------------------------------------------

resource "aws_sns_topic_subscription" "email" {
  count = var.alert_email != "" ? 1 : 0

  topic_arn = aws_sns_topic.platform_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ------------------------------------------------------------------------------
# SNS Topic: Cost Safety Net
# Dedicated topic for demo deployment cost alerts (4-hour warning).
# Separated to allow different subscription handling.
# ------------------------------------------------------------------------------

resource "aws_sns_topic" "cost_safety_net" {
  name              = "${var.project_name}-cost-safety-${var.environment}"
  kms_master_key_id = "alias/aws/sns"

  tags = merge(var.tags, {
    Name        = "${var.project_name}-cost-safety-${var.environment}"
    Environment = var.environment
    Purpose     = "Demo deployment cost safety alerts"
  })
}

resource "aws_sns_topic_subscription" "cost_safety_email" {
  count = var.alert_email != "" ? 1 : 0

  topic_arn = aws_sns_topic.cost_safety_net.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

# ------------------------------------------------------------------------------
# CloudWatch Alarm: Demo Cost Safety Net
# Triggers after 4 hours of continuous deployment as a cost safety reminder.
# Uses the estimated charges metric from AWS billing.
# Only created in demo environment.
# ------------------------------------------------------------------------------

resource "aws_cloudwatch_metric_alarm" "cost_safety_net" {
  count = var.environment == "demo" ? 1 : 0

  alarm_name          = "${var.project_name}-cost-safety-4h-${var.environment}"
  alarm_description   = "Cost safety net: demo deployment has been running for more than 4 hours. Consider tearing down to avoid charges."
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "EstimatedCharges"
  namespace           = "AWS/Billing"
  period              = 14400 # 4 hours in seconds
  statistic           = "Maximum"
  threshold           = 0
  treat_missing_data  = "notBreaching"

  dimensions = {
    Currency = "GBP"
  }

  alarm_actions = [aws_sns_topic.cost_safety_net.arn]

  tags = merge(var.tags, {
    Name        = "${var.project_name}-cost-safety-4h-${var.environment}"
    Environment = var.environment
    Purpose     = "Demo cost safety net"
  })
}
