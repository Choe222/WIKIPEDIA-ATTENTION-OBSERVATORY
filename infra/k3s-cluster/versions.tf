terraform {
  required_version = ">= 1.17.0, < 1.18.0"

  backend "s3" {
    key          = "terraform-state/k3s-cluster/terraform.tfstate"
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
      Cluster   = "wiki-obs-k3s"
    }
  }
}
