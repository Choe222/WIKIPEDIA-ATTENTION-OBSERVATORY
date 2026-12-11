variable "stream_vpc_id" {
  description = "VPC containing the Kafka broker and EMR streaming subnets."
  type        = string
}

variable "stream_subnet_ids" {
  description = "Subnets with private Kafka connectivity and routes/endpoints for required AWS APIs."
  type        = list(string)
  validation {
    condition     = length(var.stream_subnet_ids) > 0
    error_message = "At least one streaming subnet is required."
  }
}

variable "kafka_security_group_id" {
  description = "Security group attached to the EC2 Kafka broker."
  type        = string
}

variable "kafka_private_port" {
  type    = number
  default = 19092
  validation {
    condition     = var.kafka_private_port >= 1024 && var.kafka_private_port <= 65535 && floor(var.kafka_private_port) == var.kafka_private_port
    error_message = "Kafka port must be an integer between 1024 and 65535."
  }
}

variable "streaming_execution_role_name" {
  type    = string
  default = "wiki-obs-emr-stream-execution-role"
}

variable "streaming_max_cpu" {
  type    = string
  default = "20 vCPU"
}

variable "streaming_max_memory" {
  type    = string
  default = "80 GB"
}

variable "streaming_max_disk" {
  type    = string
  default = "100 GB"
}

variable "enable_s3_gateway_endpoint" {
  description = "Create an S3 Gateway VPC endpoint for the streaming subnets (Glue/Logs/STS still require interface endpoints or egress)."
  type        = bool
  default     = false
}

variable "stream_route_table_ids" {
  description = "Route table IDs associated with stream_subnet_ids when enable_s3_gateway_endpoint is true."
  type        = list(string)
  default     = []
}

resource "aws_glue_catalog_database" "streaming" {
  name = "streaming"
}

resource "aws_security_group" "streaming" {
  name_prefix = "wiki-obs-emr-stream-"
  description = "EMR streaming workers; Kafka is accessible only through its broker security group."
  vpc_id      = var.stream_vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "stream_workers" {
  security_group_id            = aws_security_group.streaming.id
  referenced_security_group_id = aws_security_group.streaming.id
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_egress_rule" "stream_workers" {
  security_group_id            = aws_security_group.streaming.id
  referenced_security_group_id = aws_security_group.streaming.id
  ip_protocol                  = "-1"
}

resource "aws_vpc_security_group_egress_rule" "stream_kafka" {
  security_group_id            = aws_security_group.streaming.id
  referenced_security_group_id = var.kafka_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = var.kafka_private_port
  to_port                      = var.kafka_private_port
}

resource "aws_vpc_security_group_ingress_rule" "kafka_from_stream" {
  security_group_id            = var.kafka_security_group_id
  referenced_security_group_id = aws_security_group.streaming.id
  ip_protocol                  = "tcp"
  from_port                    = var.kafka_private_port
  to_port                      = var.kafka_private_port
}

resource "aws_vpc_security_group_egress_rule" "stream_https" {
  security_group_id = aws_security_group.streaming.id
  description       = "S3 and AWS HTTPS APIs; routing must be provided by the selected subnets."
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_endpoint" "stream_s3" {
  count             = var.enable_s3_gateway_endpoint ? 1 : 0
  vpc_id            = var.stream_vpc_id
  service_name      = "com.amazonaws.${var.aws_region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = var.stream_route_table_ids
}

resource "aws_emrserverless_application" "streaming" {
  name          = "${var.app_name}-streaming"
  release_label = var.release_label
  type          = "spark"
  architecture  = "ARM64"

  network_configuration {
    subnet_ids         = var.stream_subnet_ids
    security_group_ids = [aws_security_group.streaming.id]
  }

  # Four 4-vCPU/16-GB executors plus one driver; no pre-initialized workers.
  maximum_capacity {
    cpu    = var.streaming_max_cpu
    memory = var.streaming_max_memory
    disk   = var.streaming_max_disk
  }

  auto_start_configuration {
    enabled = true
  }
  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 1
  }
}

output "streaming_application_id" {
  value = aws_emrserverless_application.streaming.id
}

output "streaming_application_arn" {
  value = aws_emrserverless_application.streaming.arn
}

output "streaming_execution_role_arn" {
  value = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.streaming_execution_role_name}"
}

output "streaming_security_group_id" {
  value = aws_security_group.streaming.id
}
