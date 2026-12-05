output "lakehouse_bucket_name" {
  value       = aws_s3_bucket.lakehouse.bucket
  description = "S3 bucket name for raw dumps, Iceberg warehouse, checkpoints, and Terraform state"
}

output "lakehouse_bucket_arn" {
  value       = aws_s3_bucket.lakehouse.arn
  description = "ARN of the lakehouse S3 bucket"
}
