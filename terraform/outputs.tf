output "raw_bucket_name" {
  description = "Name of the raw landing S3 bucket."
  value       = aws_s3_bucket.lakehouse["raw"].bucket
}

output "bronze_bucket_name" {
  description = "Name of the cleaned/deduplicated bronze S3 bucket."
  value       = aws_s3_bucket.lakehouse["bronze"].bucket
}

output "gold_bucket_name" {
  description = "Name of the curated star-schema gold S3 bucket."
  value       = aws_s3_bucket.lakehouse["gold"].bucket
}

output "kms_key_arn" {
  description = "ARN of the customer-managed KMS key encrypting all buckets."
  value       = aws_kms_key.lakehouse.arn
}

output "kms_key_alias" {
  description = "Alias of the customer-managed KMS key."
  value       = aws_kms_alias.lakehouse.name
}

output "etl_runner_role_arn" {
  description = "ARN of the least-privilege IAM role for ETL execution."
  value       = aws_iam_role.etl_runner.arn
}

output "glue_bronze_database" {
  description = "Glue Data Catalog database name for bronze tables."
  value       = var.glue_bronze_database_name
}

output "glue_gold_database" {
  description = "Glue Data Catalog database name for gold tables."
  value       = var.glue_gold_database_name
}
