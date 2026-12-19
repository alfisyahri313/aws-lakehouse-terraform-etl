"""Environment-driven configuration for LocalStack and real AWS deployments."""

from __future__ import annotations

import os
from dataclasses import dataclass

DEFAULT_LOCALSTACK_ENDPOINT = "http://localhost:4566"


def _parse_bool(value: str | None, default: bool = False) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class LakehouseConfig:
    """Runtime settings shared across ingestion, transformation, and tests."""

    aws_region: str = "us-east-1"
    endpoint_url: str | None = DEFAULT_LOCALSTACK_ENDPOINT
    raw_bucket: str = "lakehouse-raw"
    bronze_bucket: str = "lakehouse-bronze"
    gold_bucket: str = "lakehouse-gold"
    kms_key_id: str | None = "alias/lakehouse-data"
    etl_role_arn: str | None = None
    glue_bronze_database: str = "lakehouse_bronze"
    glue_gold_database: str = "lakehouse_gold"

    @property
    def is_localstack(self) -> bool:
        return bool(self.endpoint_url)

    @property
    def s3_addressing_style(self) -> str:
        return "path" if self.is_localstack else "virtual"

    @classmethod
    def from_env(cls) -> LakehouseConfig:
        use_localstack = _parse_bool(os.getenv("USE_LOCALSTACK"), default=True)
        explicit_endpoint = os.getenv("AWS_ENDPOINT_URL")
        if explicit_endpoint is not None:
            endpoint_url = explicit_endpoint.strip() or None
        else:
            endpoint_url = DEFAULT_LOCALSTACK_ENDPOINT if use_localstack else None

        kms_key_raw = os.getenv("KMS_KEY_ID", "alias/lakehouse-data").strip()
        role_arn_raw = os.getenv("ETL_ROLE_ARN", "").strip()

        return cls(
            aws_region=os.getenv("AWS_REGION", "us-east-1"),
            endpoint_url=endpoint_url,
            raw_bucket=os.getenv("RAW_BUCKET", "lakehouse-raw"),
            bronze_bucket=os.getenv("BRONZE_BUCKET", "lakehouse-bronze"),
            gold_bucket=os.getenv("GOLD_BUCKET", "lakehouse-gold"),
            kms_key_id=kms_key_raw or None,
            etl_role_arn=role_arn_raw or None,
            glue_bronze_database=os.getenv("GLUE_BRONZE_DATABASE", "lakehouse_bronze"),
            glue_gold_database=os.getenv("GLUE_GOLD_DATABASE", "lakehouse_gold"),
        )
