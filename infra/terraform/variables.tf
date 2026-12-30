variable "aws_region" {
  type        = string
  default     = "ap-south-1"
  description = "AWS region for the MetroMart serverless data lake"
}

variable "environment" {
  type        = string
  default     = "dev"
  description = "Deployment environment (dev, staging, prod)"
}

variable "bucket_name" {
  type        = string
  default     = "metromart-datalake-dev"
  description = "Primary S3 data lake bucket name"
}

variable "kinesis_shard_count" {
  type        = number
  default     = 4
  description = "Number of shards for order/payment event stream"
}
