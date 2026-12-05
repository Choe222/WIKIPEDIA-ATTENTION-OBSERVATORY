variable "aws_region" {
  type        = string
  default     = "ap-southeast-2"
  description = "Pinned AWS region to avoid cross-region data transfer fees"
}

variable "bucket_name" {
  type        = string
  description = "Globally unique S3 bucket name, must start with wiki-obs-"

  validation {
    condition     = startswith(var.bucket_name, "wiki-obs-")
    error_message = "bucket_name must start with 'wiki-obs-' to match the IAM least-privilege policy."
  }
}
