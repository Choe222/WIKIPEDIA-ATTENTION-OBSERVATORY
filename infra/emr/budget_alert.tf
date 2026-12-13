variable "enable_budget_alert" {
  description = "Create an optional AWS Budgets monthly cost alert (email alerting only; not a hard AWS billing cutoff)."
  type        = bool
  default     = false
}

variable "budget_limit_usd" {
  description = "Monthly AWS Budgets alert threshold in USD when enable_budget_alert is true."
  type        = number
  default     = null
}

variable "budget_alert_email" {
  description = "Notification email address for 80% and 100% AWS Budgets cost alerts."
  type        = string
  default     = ""
}

# Note: AWS Budgets triggers email alerts after spend thresholds are crossed;
# hard per-run cost containment is enforced locally via scripts/cost_ledger.py
# and scripts/stream_emr_controller.py + watchdog.tf deadlines.
resource "aws_budgets_budget" "monthly_cost" {
  count = var.enable_budget_alert ? 1 : 0

  name         = "wiki-obs-monthly-budget"
  budget_type  = "COST"
  limit_amount = var.budget_limit_usd == null ? null : format("%.2f", var.budget_limit_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  lifecycle {
    precondition {
      condition     = try(var.budget_limit_usd >= 0.01, false) && trimspace(var.budget_alert_email) != ""
      error_message = "Set a positive budget_limit_usd and budget_alert_email when enabling alerts."
    }
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = var.budget_alert_email != "" ? [var.budget_alert_email] : []
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = var.budget_alert_email != "" ? [var.budget_alert_email] : []
  }
}
