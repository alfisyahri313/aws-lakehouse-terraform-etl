"""boto3 session and client factories for LocalStack and real AWS."""

from __future__ import annotations

from typing import Any

import boto3
from botocore.config import Config as BotoConfig

from lakehouse.config import LakehouseConfig


def build_boto3_session(config: LakehouseConfig) -> boto3.Session:
    """Create a boto3 session, optionally assuming the least-privilege ETL role."""
    session_kwargs: dict[str, Any] = {"region_name": config.aws_region}
    if config.is_localstack:
        session_kwargs["aws_access_key_id"] = "test"
        session_kwargs["aws_secret_access_key"] = "test"

    base_session = boto3.Session(**session_kwargs)
    if not config.etl_role_arn:
        return base_session

    sts = base_session.client("sts", endpoint_url=config.endpoint_url)
    creds = sts.assume_role(
        RoleArn=config.etl_role_arn,
        RoleSessionName="lakehouse-etl-session",
    )["Credentials"]
    return boto3.Session(
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
        region_name=config.aws_region,
    )


def get_s3_client(config: LakehouseConfig, session: boto3.Session | None = None) -> Any:
    sess = session or build_boto3_session(config)
    return sess.client(
        "s3",
        endpoint_url=config.endpoint_url,
        config=BotoConfig(s3={"addressing_style": config.s3_addressing_style}),
    )


def get_glue_client(config: LakehouseConfig, session: boto3.Session | None = None) -> Any:
    sess = session or build_boto3_session(config)
    return sess.client("glue", endpoint_url=config.endpoint_url)


def get_kms_client(config: LakehouseConfig, session: boto3.Session | None = None) -> Any:
    sess = session or build_boto3_session(config)
    return sess.client("kms", endpoint_url=config.endpoint_url)


def get_iam_client(config: LakehouseConfig, session: boto3.Session | None = None) -> Any:
    sess = session or build_boto3_session(config)
    return sess.client("iam", endpoint_url=config.endpoint_url)


def put_object_encrypted(
    s3_client: Any,
    *,
    bucket: str,
    key: str,
    body: bytes,
    content_type: str,
    kms_key_id: str | None = None,
    metadata: dict[str, str] | None = None,
) -> None:
    """Upload bytes to S3 using SSE-KMS when a KMS key identifier is configured."""
    kwargs: dict[str, Any] = {
        "Bucket": bucket,
        "Key": key,
        "Body": body,
        "ContentType": content_type,
    }
    if kms_key_id:
        kwargs["ServerSideEncryption"] = "aws:kms"
        kwargs["SSEKMSKeyId"] = kms_key_id
    if metadata:
        kwargs["Metadata"] = metadata
    s3_client.put_object(**kwargs)
