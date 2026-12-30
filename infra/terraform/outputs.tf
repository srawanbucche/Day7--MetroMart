output "datalake_bucket_name" {
  value = aws_s3_bucket.datalake.id
}

output "kms_key_arn" {
  value = aws_kms_key.datalake.arn
}

output "kinesis_stream_arn" {
  value = aws_kinesis_stream.events.arn
}

output "glue_database_name" {
  value = aws_glue_catalog_database.curated.name
}

output "athena_workgroup_name" {
  value = aws_athena_workgroup.analytics.name
}
