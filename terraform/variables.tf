variable "aws_region" {
  description = "AWS region for all lakehouse resources."
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment tag (e.g., local, dev, prod)."
  type        = string
  default     = "local"
}

variable "bucket_prefix" {
  description = "Optional globally unique prefix for S3 buckets in real AWS (e.g., 'myorg-prod-'). Leave empty locally for lakehouse-raw/bronze/gold."
  type        = string
  default     = ""
}

variable "use_localstack" {
  description = "Route AWS provider calls to LocalStack instead of real AWS."
  type        = bool
  default     = false
}

variable "localstack_endpoint" {
  description = "LocalStack gateway endpoint URL."
  type        = string
  default     = "http://localhost:4566"
}

variable "enable_glue_catalog" {
  description = "Provision Glue Data Catalog databases and tables (set false for LocalStack Community where Glue is Pro-only)."
  type        = bool
  default     = true
}

variable "glue_gold_database_name" {
  description = "Glue Data Catalog database name for Gold star-schema marts."
  type        = string
  default     = "lakehouse_gold"
}

variable "glue_bronze_database_name" {
  description = "Glue Data Catalog database name for cleaned Bronze tables."
  type        = string
  default     = "lakehouse_bronze"
}

variable "raw_ia_transition_days" {
  description = "Days before raw objects transition to STANDARD_IA."
  type        = number
  default     = 30
}

variable "raw_glacier_transition_days" {
  description = "Days before raw objects transition to GLACIER."
  type        = number
  default     = 90
}

variable "bronze_ia_transition_days" {
  description = "Days before bronze objects transition to STANDARD_IA."
  type        = number
  default     = 60
}

variable "kms_deletion_window_days" {
  description = "Waiting period (7-30 days) before scheduled KMS key deletion."
  type        = number
  default     = 7
}

variable "force_destroy_buckets" {
  description = "Allow Terraform to destroy non-empty S3 buckets (use true only for local/ephemeral environments)."
  type        = bool
  default     = false
}
