provider "aws" {
  region = var.aws_region

  access_key = var.use_localstack ? "test" : null
  secret_key = var.use_localstack ? "test" : null

  skip_credentials_validation = var.use_localstack
  skip_metadata_api_check     = var.use_localstack
  skip_requesting_account_id  = var.use_localstack
  s3_use_path_style           = var.use_localstack

  endpoints {
    glue = var.use_localstack ? var.localstack_endpoint : null
    iam  = var.use_localstack ? var.localstack_endpoint : null
    kms  = var.use_localstack ? var.localstack_endpoint : null
    s3   = var.use_localstack ? var.localstack_endpoint : null
    sts  = var.use_localstack ? var.localstack_endpoint : null
  }

  default_tags {
    tags = {
      Project     = "aws-lakehouse-terraform-etl"
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}
