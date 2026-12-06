terraform {
  required_version = ">= 1.17.0, < 1.18.0"

  backend "s3" {
    key          = "terraform-state/emr/terraform.tfstate"
    encrypt      = true
    use_lockfile = true
  }

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.75.0"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project   = "wiki-obs"
      ManagedBy = "terraform"
      Layer     = "distributed-emr"
    }
  }
}

variable "aws_region" {
  type    = string
  default = "ap-southeast-2"
}

variable "app_name" {
  type    = string
  default = "wiki-obs-spark-arm64"
}

variable "release_label" {
  type    = string
  default = "emr-7.8.0"
}

variable "execution_role_name" {
  type    = string
  default = "wiki-obs-emr-execution-role"
}

data "aws_caller_identity" "current" {}

resource "aws_glue_catalog_database" "silver" {
  name = "silver"
}

resource "aws_glue_catalog_database" "gold" {
  name = "gold"
}

resource "aws_emrserverless_application" "spark" {
  name          = var.app_name
  release_label = var.release_label
  type          = "spark"
  architecture  = "ARM64"

  maximum_capacity {
    cpu    = "72 vCPU"
    memory = "288 GB"
    disk   = "1500 GB"
  }

  auto_start_configuration {
    enabled = true
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 1
  }
}

output "emr_application_id" {
  value = aws_emrserverless_application.spark.id
}

output "emr_application_arn" {
  value = aws_emrserverless_application.spark.arn
}

output "execution_role_arn" {
  value = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${var.execution_role_name}"
}
