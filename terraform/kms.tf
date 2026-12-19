data "aws_caller_identity" "current" {}

data "aws_iam_policy_document" "lakehouse_kms" {
  statement {
    sid    = "EnableRootAccountPermissions"
    effect = "Allow"

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
    }

    actions   = ["kms:*"]
    resources = ["*"]
  }

  statement {
    sid    = "AllowS3ServiceToUseKey"
    effect = "Allow"

    principals {
      type        = "Service"
      identifiers = ["s3.amazonaws.com"]
    }

    actions = [
      "kms:Encrypt",
      "kms:Decrypt",
      "kms:ReEncrypt*",
      "kms:GenerateDataKey*",
      "kms:DescribeKey",
    ]

    resources = ["*"]

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_kms_key" "lakehouse" {
  description             = "Customer-managed KMS key for S3 Medallion lakehouse encryption at rest."
  deletion_window_in_days = var.kms_deletion_window_days
  enable_key_rotation     = true
  policy                  = data.aws_iam_policy_document.lakehouse_kms.json

  tags = {
    Name = "${var.bucket_prefix}lakehouse-data-key"
  }
}

resource "aws_kms_alias" "lakehouse" {
  name          = "alias/${var.bucket_prefix}lakehouse-data"
  target_key_id = aws_kms_key.lakehouse.key_id
}
