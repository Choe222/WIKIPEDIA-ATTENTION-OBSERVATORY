variable "aws_region" {
  type        = string
  default     = "ap-southeast-2"
  description = "Pinned AWS region"
}

variable "allowed_ssh_cidr" {
  type        = string
  description = "Owner public IP in CIDR notation, e.g. x.x.x.x/32"

  validation {
    condition     = !endswith(var.allowed_ssh_cidr, "/0")
    error_message = "SSH must not be open to 0.0.0.0/0. Use a /32 CIDR block."
  }
}

variable "ssh_public_key" {
  type        = string
  description = "Contents of ~/.ssh/wiki_obs_ed25519.pub"
}

variable "instance_type" {
  type        = string
  default     = "t3.medium"
  description = "Must be in IAM allowlist: t3.micro/small/medium, m6i.large/xlarge/4xlarge, c6i.large/xlarge"
}

variable "root_volume_size_gb" {
  type        = number
  default     = 30
  description = "Root EBS volume size in GB"

  validation {
    condition     = var.root_volume_size_gb >= 20 && var.root_volume_size_gb <= 100
    error_message = "Root volume size must be between 20 and 100 GB to comply with the IAM policy."
  }
}

variable "use_spot" {
  type        = bool
  default     = true
  description = "Use one-time Spot Instance to reduce compute cost"
}

variable "auto_shutdown_minutes" {
  type        = number
  default     = 240
  description = "OS-level auto-terminate watchdog timer in minutes"
}
