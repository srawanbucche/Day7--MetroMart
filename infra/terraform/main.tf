terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# Customer-Managed KMS Key with annual rotation
resource "aws_kms_key" "datalake" {
  description             = "MetroMart Data Lake SSE-KMS key"
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = file("${path.module}/../../security/policies/kms_key_policy.json")
  tags = {
    Project     = "metromart-datalake"
    Environment = var.environment
  }
}

resource "aws_kms_alias" "datalake" {
  name          = "alias/metromart-datalake-key"
  target_key_id = aws_kms_key.datalake.key_id
}

# S3 Data Lake Bucket (raw/, quarantine/, curated/, restricted/, athena-results/)
resource "aws_s3_bucket" "datalake" {
  bucket = var.bucket_name
  tags = {
    Project     = "metromart-datalake"
    Environment = var.environment
  }
}

resource "aws_s3_bucket_versioning" "datalake" {
  bucket = aws_s3_bucket.datalake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.datalake.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "datalake" {
  bucket                  = aws_s3_bucket.datalake.id
  block_public_acls       = true
  ignore_public_acls      = true
  block_public_policy     = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_policy" "datalake" {
  bucket = aws_s3_bucket.datalake.id
  policy = file("${path.module}/../../security/policies/s3_bucket_policy.json")
}

resource "aws_s3_bucket_lifecycle_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id
  rule {
    id     = "RawZoneTieredRetention"
    status = "Enabled"
    filter { prefix = "raw/" }
    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }
    transition {
      days          = 90
      storage_class = "GLACIER_IR"
    }
    transition {
      days          = 365
      storage_class = "DEEP_ARCHIVE"
    }
  }
  rule {
    id     = "QuarantineExpiration"
    status = "Enabled"
    filter { prefix = "quarantine/" }
    expiration { days = 90 }
  }
}

# Kinesis Data Stream for order & payment events
resource "aws_kinesis_stream" "events" {
  name             = "metromart-order-payment-events"
  shard_count      = var.kinesis_shard_count
  retention_period = 168
  encryption_type  = "KMS"
  kms_key_id       = aws_kms_key.datalake.arn
}

# DynamoDB Ingestion Ledger & Watermark State Store
resource "aws_dynamodb_table" "ingestion_ledger" {
  name         = "metromart-ingestion-ledger"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "object_key"
  range_key    = "version_id"
  attribute {
    name = "object_key"
    type = "S"
  }
  attribute {
    name = "version_id"
    type = "S"
  }
  server_side_encryption {
    enabled     = true
    kms_key_arn = aws_kms_key.datalake.arn
  }
}

# AWS Glue Data Catalog Database
resource "aws_glue_catalog_database" "curated" {
  name         = "metromart_curated"
  description  = "MetroMart analytics-ready Snappy Parquet tables"
  location_uri = "s3://${aws_s3_bucket.datalake.id}/curated/"
}

# Amazon Athena Workgroup with enforced encryption & scan cutoff
resource "aws_athena_workgroup" "analytics" {
  name = "metromart-analytics"
  configuration {
    enforce_workgroup_configuration = true
    bytes_scanned_cutoff_per_query  = 10737418240
    result_configuration {
      output_location = "s3://${aws_s3_bucket.datalake.id}/athena-results/"
      encryption_configuration {
        encryption_option = "SSE_KMS"
        kms_key_arn       = aws_kms_key.datalake.arn
      }
    }
  }
}

# CloudWatch Alarm for Failed Pipeline Runs & High Rejection Rate
resource "aws_cloudwatch_metric_alarm" "high_rejection_rate" {
  alarm_name          = "MetroMart-HighRejectionRate"
  namespace           = "MetroMart/DataLake"
  metric_name         = "RejectionRatePct"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 10.0
  comparison_operator = "GreaterThanThreshold"
  alarm_description   = "Triggers when quarantine rejection rate exceeds 10%."
}
