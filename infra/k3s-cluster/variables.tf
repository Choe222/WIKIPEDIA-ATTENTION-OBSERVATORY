variable "aws_region" {
  type        = string
  default     = "ap-southeast-2"
  description = "Pinned AWS region"
}

variable "instance_type" {
  type        = string
  default     = "m6i.large"
  description = "EC2 instance type for both k3s server and worker nodes"
}

variable "worker_count" {
  type        = number
  default     = 3
  description = "Number of dedicated k3s agent worker nodes (total nodes = 1 server + worker_count)"

  validation {
    condition     = var.worker_count >= 1 && var.worker_count <= 7
    error_message = "worker_count must be between 1 and 7."
  }
}

variable "root_volume_size_gb" {
  type        = number
  default     = 50
  description = "Encrypted gp3 root EBS volume size per node (<= 100 GB)"

  validation {
    condition     = var.root_volume_size_gb >= 20 && var.root_volume_size_gb <= 100
    error_message = "root_volume_size_gb must be between 20 and 100 GB."
  }
}

variable "auto_shutdown_minutes" {
  type        = number
  default     = 540
  description = "Hard OS-level shutdown watchdog timer in minutes (strictly < 600 / 10h)"

  validation {
    condition     = var.auto_shutdown_minutes >= 30 && var.auto_shutdown_minutes < 600
    error_message = "auto_shutdown_minutes must be between 30 and 599 (< 10 hours)."
  }
}

variable "iam_instance_profile_name" {
  type        = string
  default     = "wiki-obs-compute-role"
  description = "Pre-created IAM instance profile name attached to EC2 nodes"
}

variable "ssh_security_group_name" {
  type        = string
  default     = "launch-wizard-1"
  description = "Pre-existing VPC security group permitting SSH access to control node"
}

variable "ssh_public_key" {
  type        = string
  default     = ""
  sensitive   = true
  description = "Optional SSH public key appended to /home/ubuntu/.ssh/authorized_keys"
}

variable "k3s_version" {
  type        = string
  default     = "v1.31.4+k3s1"
  description = "Pinned k3s Kubernetes release version"
}

variable "k3s_token" {
  type        = string
  default     = "wiki-obs-ephemeral-cluster-token"
  sensitive   = true
  description = "Cluster join token shared between k3s server and agents"
}
