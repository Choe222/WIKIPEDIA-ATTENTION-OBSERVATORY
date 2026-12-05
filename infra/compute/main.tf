data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

data "aws_route_tables" "default" {
  vpc_id = data.aws_vpc.default.id
}

data "aws_ami" "ubuntu_2404" {
  most_recent = true
  owners      = ["099720109477"] # Canonical

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

data "aws_iam_instance_profile" "compute" {
  name = "wiki-obs-compute-role"
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = data.aws_vpc.default.id
  service_name      = "com.amazonaws.${var.aws_region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = data.aws_route_tables.default.ids
}

resource "aws_key_pair" "compute" {
  key_name   = "wiki-obs-ed25519"
  public_key = var.ssh_public_key
}

resource "aws_security_group" "compute" {
  name        = "wiki-obs-compute-sg"
  description = "SSH only from owner IP; UI ports accessed via SSH tunnel"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "SSH from owner IP"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.allowed_ssh_cidr]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "compute" {
  ami                                  = data.aws_ami.ubuntu_2404.id
  instance_type                        = var.instance_type
  subnet_id                            = data.aws_subnets.default.ids[0]
  vpc_security_group_ids               = [aws_security_group.compute.id]
  key_name                             = aws_key_pair.compute.key_name
  iam_instance_profile                 = data.aws_iam_instance_profile.compute.name
  instance_initiated_shutdown_behavior = "terminate"

  dynamic "instance_market_options" {
    for_each = var.use_spot ? [1] : []
    content {
      market_type = "spot"
      spot_options {
        instance_interruption_behavior = "terminate"
        spot_instance_type             = "one-time"
      }
    }
  }

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.root_volume_size_gb
    encrypted             = true
    delete_on_termination = true
  }

  volume_tags = {
    Project   = "wiki-obs"
    ManagedBy = "terraform"
  }

  user_data = <<-EOF
    #!/usr/bin/env bash
    set -euxo pipefail

    shutdown -h +${var.auto_shutdown_minutes} "Auto-terminate watchdog triggered"

    apt-get update -y
    apt-get install -y ca-certificates curl gnupg git make tmux

    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg
    chmod a+r /etc/apt/keyrings/docker.gpg

    echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu noble stable" \
      > /etc/apt/sources.list.d/docker.list

    apt-get update -y
    apt-get install -y docker-ce docker-ce-cli containerd.io docker-compose-plugin
    usermod -aG docker ubuntu
  EOF

  tags = {
    Name = "wiki-obs-compute"
  }
}

resource "aws_cloudwatch_metric_alarm" "idle_terminate" {
  alarm_name          = "wiki-obs-ec2-idle-terminate"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = 6
  metric_name         = "CPUUtilization"
  namespace           = "AWS/EC2"
  period              = 900
  statistic           = "Average"
  threshold           = 2
  treat_missing_data  = "notBreaching"

  dimensions = {
    InstanceId = aws_instance.compute.id
  }

  alarm_actions = [
    "arn:aws:automate:${var.aws_region}:ec2:terminate"
  ]
}
