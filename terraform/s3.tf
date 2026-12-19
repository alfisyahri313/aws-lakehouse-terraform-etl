locals {
  buckets = {
    raw    = "${var.bucket_prefix}lakehouse-raw"
    bronze = "${var.bucket_prefix}lakehouse-bronze"
    gold   = "${var.bucket_prefix}lakehouse-gold"
  }
}

resource "aws_s3_bucket" "lakehouse" {
  for_each = local.buckets

  bucket        = each.value
  force_destroy = var.force_destroy_buckets

  tags = {
    Name  = each.value
    Layer = each.key
  }
}

resource "aws_s3_bucket_public_access_block" "lakehouse" {
  for_each = aws_s3_bucket.lakehouse

  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "lakehouse" {
  for_each = aws_s3_bucket.lakehouse

  bucket = each.value.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_versioning" "lakehouse" {
  for_each = aws_s3_bucket.lakehouse

  bucket = each.value.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lakehouse" {
  for_each = aws_s3_bucket.lakehouse

  bucket = each.value.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.lakehouse.arn
    }

    bucket_key_enabled = true
  }
}

# Enforce TLS in real AWS. Skipped on LocalStack because the local gateway uses plain HTTP.
data "aws_iam_policy_document" "deny_insecure_transport" {
  for_each = var.use_localstack ? {} : aws_s3_bucket.lakehouse

  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    resources = [
      each.value.arn,
      "${each.value.arn}/*",
    ]

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "deny_insecure_transport" {
  for_each = data.aws_iam_policy_document.deny_insecure_transport

  bucket = aws_s3_bucket.lakehouse[each.key].id
  policy = each.value.json
}

resource "aws_s3_bucket_lifecycle_configuration" "raw" {
  bucket = aws_s3_bucket.lakehouse["raw"].id

  rule {
    id     = "raw-tiering-and-cleanup"
    status = "Enabled"

    filter {}

    transition {
      days          = var.raw_ia_transition_days
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = var.raw_glacier_transition_days
      storage_class = "GLACIER"
    }

    noncurrent_version_expiration {
      noncurrent_days = 30
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  depends_on = [aws_s3_bucket_versioning.lakehouse]
}

resource "aws_s3_bucket_lifecycle_configuration" "bronze" {
  bucket = aws_s3_bucket.lakehouse["bronze"].id

  rule {
    id     = "bronze-tiering-and-cleanup"
    status = "Enabled"

    filter {}

    transition {
      days          = var.bronze_ia_transition_days
      storage_class = "STANDARD_IA"
    }

    noncurrent_version_expiration {
      noncurrent_days = 60
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  depends_on = [aws_s3_bucket_versioning.lakehouse]
}

resource "aws_s3_bucket_lifecycle_configuration" "gold" {
  bucket = aws_s3_bucket.lakehouse["gold"].id

  rule {
    id     = "gold-cleanup"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 90
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  depends_on = [aws_s3_bucket_versioning.lakehouse]
}
