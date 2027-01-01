terraform {
  required_version = ">= 1.9, < 2"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}
variable "enabled" {
  type    = bool
  default = false
}
variable "region" {
  type    = string
  default = "ap-south-1"
}
variable "account_id" {
  type    = string
  default = ""
  validation {
    condition     = !var.enabled || can(regex("^[0-9]{12}$", var.account_id))
    error_message = "Provide the authorized AWS account ID."
  }
}
variable "alert_email" {
  type    = string
  default = ""
  validation {
    condition     = !var.enabled || can(regex("^[^@ ]+@[^@ ]+$", var.alert_email))
    error_message = "A budget notification recipient is required."
  }
}
variable "monthly_usd" {
  type    = number
  default = 0
  validation {
    condition     = !var.enabled || var.monthly_usd > 0
    error_message = "Specify a positive monthly budget."
  }
}
provider "aws" {
  region                      = var.region
  allowed_account_ids         = var.enabled ? [var.account_id] : null
  skip_credentials_validation = !var.enabled
  skip_metadata_api_check     = !var.enabled
  skip_requesting_account_id  = !var.enabled
  default_tags {
    tags = { Project = "atlas", Environment = "benchmark" }
  }
}
locals {
  deployments = var.enabled ? toset(["atlas-benchmark"]) : toset([])
}
resource "aws_budgets_budget" "guard" {
  for_each     = local.deployments
  name         = each.key
  budget_type  = "COST"
  limit_amount = tostring(var.monthly_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }
}
resource "aws_s3_bucket" "lake" {
  for_each      = local.deployments
  bucket_prefix = "atlas-bench-"
  force_destroy = false
  depends_on    = [aws_budgets_budget.guard]
}
resource "aws_s3_bucket_public_access_block" "lake" {
  for_each                = aws_s3_bucket.lake
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  for_each = aws_s3_bucket.lake
  bucket   = each.value.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}
resource "aws_s3_bucket_versioning" "lake" {
  for_each = aws_s3_bucket.lake
  bucket   = each.value.id
  versioning_configuration {
    status = "Enabled"
  }
}
resource "aws_s3_bucket_lifecycle_configuration" "scratch" {
  for_each   = aws_s3_bucket.lake
  bucket     = each.value.id
  depends_on = [aws_s3_bucket_versioning.lake]
  rule {
    id     = "expire-scratch"
    status = "Enabled"
    filter {
      prefix = "scratch/"
    }
    expiration {
      days = 7
    }
    noncurrent_version_expiration {
      noncurrent_days = 7
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}
resource "aws_ecr_repository" "api" {
  for_each             = local.deployments
  name                 = "${each.key}/api"
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration {
    scan_on_push = true
  }
  depends_on = [aws_budgets_budget.guard]
}
