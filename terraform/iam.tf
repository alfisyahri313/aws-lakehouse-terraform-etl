# In production, tighten the trust principal to a specific compute role
# (e.g., ECS task role, AWS Lambda execution role, EKS IRSA, or GitHub OIDC role).
data "aws_iam_policy_document" "etl_assume_role" {
  statement {
    sid     = "AllowAccountPrincipalToAssumeETLRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"]
    }
  }
}

resource "aws_iam_role" "etl_runner" {
  name               = "${var.bucket_prefix}lakehouse-etl-runner"
  assume_role_policy = data.aws_iam_policy_document.etl_assume_role.json
  description        = "Least-privilege IAM role for ingestion and medallion ETL jobs."
}

data "aws_iam_policy_document" "etl_least_privilege" {
  statement {
    sid     = "ListRawBucketPrefixes"
    effect  = "Allow"
    actions = ["s3:ListBucket"]

    resources = [aws_s3_bucket.lakehouse["raw"].arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["events/*", "orders/*"]
    }
  }

  statement {
    sid    = "ReadWriteRawIngestPrefixes"
    effect = "Allow"

    actions = [
      "s3:GetObject",
      "s3:PutObject",
    ]

    resources = [
      "${aws_s3_bucket.lakehouse["raw"].arn}/events/*",
      "${aws_s3_bucket.lakehouse["raw"].arn}/orders/*",
    ]
  }

  statement {
    sid     = "ListBronzeAndGoldBuckets"
    effect  = "Allow"
    actions = ["s3:ListBucket"]

    resources = [
      aws_s3_bucket.lakehouse["bronze"].arn,
      aws_s3_bucket.lakehouse["gold"].arn,
    ]
  }

  statement {
    sid    = "ReadWriteBronzePrefixes"
    effect = "Allow"

    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
    ]

    resources = [
      "${aws_s3_bucket.lakehouse["bronze"].arn}/events/*",
      "${aws_s3_bucket.lakehouse["bronze"].arn}/orders/*",
      "${aws_s3_bucket.lakehouse["bronze"].arn}/quarantine/*",
    ]
  }

  statement {
    sid    = "ReadWriteGoldTablePrefixes"
    effect = "Allow"

    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
    ]

    resources = [
      "${aws_s3_bucket.lakehouse["gold"].arn}/dim_products/*",
      "${aws_s3_bucket.lakehouse["gold"].arn}/dim_customers/*",
      "${aws_s3_bucket.lakehouse["gold"].arn}/dim_date/*",
      "${aws_s3_bucket.lakehouse["gold"].arn}/fct_orders/*",
      "${aws_s3_bucket.lakehouse["gold"].arn}/mart_daily_revenue/*",
      "${aws_s3_bucket.lakehouse["gold"].arn}/mart_daily_funnel/*",
    ]
  }

  statement {
    sid    = "UseLakehouseKMSKeyOnly"
    effect = "Allow"

    actions = [
      "kms:Encrypt",
      "kms:Decrypt",
      "kms:ReEncrypt*",
      "kms:GenerateDataKey*",
      "kms:DescribeKey",
    ]

    resources = [aws_kms_key.lakehouse.arn]
  }

  statement {
    sid    = "ManageLakehouseGlueCatalogMetadata"
    effect = "Allow"

    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartitions",
      "glue:CreatePartition",
      "glue:BatchCreatePartition",
      "glue:UpdatePartition",
    ]

    resources = [
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/${var.glue_bronze_database_name}",
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:database/${var.glue_gold_database_name}",
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${var.glue_bronze_database_name}/*",
      "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/${var.glue_gold_database_name}/*",
    ]
  }
}

resource "aws_iam_policy" "etl_least_privilege" {
  name        = "${var.bucket_prefix}lakehouse-etl-least-privilege"
  description = "Scoped S3, KMS, and Glue permissions for the lakehouse ETL runner."
  policy      = data.aws_iam_policy_document.etl_least_privilege.json
}

resource "aws_iam_role_policy_attachment" "etl_runner" {
  role       = aws_iam_role.etl_runner.name
  policy_arn = aws_iam_policy.etl_least_privilege.arn
}
