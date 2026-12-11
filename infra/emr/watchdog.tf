variable "enable_deadline_watchdog" {
  description = "Provision the independent EventBridge Scheduler + Lambda deadline cancellation watchdog."
  type        = bool
  default     = false
}

variable "watchdog_lambda_zip_path" {
  description = "Path to the packaged cancel_emr_job.zip deployment bundle."
  type        = string
  default     = "lambda/cancel_emr_job.zip"
}

resource "aws_iam_role" "deadline_watchdog" {
  count = var.enable_deadline_watchdog ? 1 : 0
  name  = "${var.app_name}-deadline-watchdog-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Service = "lambda.amazonaws.com"
        }
        Action = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "deadline_watchdog" {
  count = var.enable_deadline_watchdog ? 1 : 0
  name  = "${var.app_name}-deadline-watchdog-policy"
  role  = aws_iam_role.deadline_watchdog[0].id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "CancelStreamingJobsOnly"
        Effect = "Allow"
        Action = [
          "emr-serverless:GetJobRun",
          "emr-serverless:ListJobRuns",
          "emr-serverless:CancelJobRun"
        ]
        Resource = [
          aws_emrserverless_application.streaming.arn,
          "${aws_emrserverless_application.streaming.arn}/jobruns/*"
        ]
      },
      {
        Sid    = "WatchdogCloudWatchLogs"
        Effect = "Allow"
        Action = [
          "logs:CreateLogGroup",
          "logs:CreateLogStream",
          "logs:PutLogEvents"
        ]
        Resource = "arn:aws:logs:${var.aws_region}:${data.aws_caller_identity.current.account_id}:log-group:/aws/lambda/${var.app_name}-deadline-watchdog:*"
      }
    ]
  })
}

resource "aws_lambda_function" "deadline_watchdog" {
  count         = var.enable_deadline_watchdog ? 1 : 0
  function_name = "${var.app_name}-deadline-watchdog"
  role          = aws_iam_role.deadline_watchdog[0].arn
  runtime       = "python3.12"
  handler       = "cancel_emr_job.lambda_handler"
  filename      = var.watchdog_lambda_zip_path
  timeout       = 30

  environment {
    variables = {
      EMR_APPLICATION_ID = aws_emrserverless_application.streaming.id
    }
  }
}

resource "aws_iam_role" "watchdog_scheduler" {
  count = var.enable_deadline_watchdog ? 1 : 0
  name  = "${var.app_name}-watchdog-scheduler-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Principal = {
          Service = "scheduler.amazonaws.com"
        }
        Action = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "watchdog_scheduler" {
  count = var.enable_deadline_watchdog ? 1 : 0
  name  = "${var.app_name}-watchdog-scheduler-invoke"
  role  = aws_iam_role.watchdog_scheduler[0].id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "InvokeWatchdogLambdaOnly"
        Effect   = "Allow"
        Action   = ["lambda:InvokeFunction"]
        Resource = aws_lambda_function.deadline_watchdog[0].arn
      }
    ]
  })
}

output "watchdog_lambda_arn" {
  value = var.enable_deadline_watchdog ? aws_lambda_function.deadline_watchdog[0].arn : null
}

output "watchdog_scheduler_role_arn" {
  value = var.enable_deadline_watchdog ? aws_iam_role.watchdog_scheduler[0].arn : null
}
