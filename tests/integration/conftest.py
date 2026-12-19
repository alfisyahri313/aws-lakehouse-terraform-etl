from __future__ import annotations

import urllib.error
import urllib.request

import pytest

from lakehouse.aws_client import get_glue_client, get_iam_client, get_kms_client, get_s3_client
from lakehouse.config import LakehouseConfig


def _localstack_reachable(endpoint_url: str) -> bool:
    try:
        with urllib.request.urlopen(f"{endpoint_url}/_localstack/health", timeout=2) as resp:
            return resp.status == 200
    except (urllib.error.URLError, TimeoutError):
        return False


@pytest.fixture(scope="session")
def lakehouse_config() -> LakehouseConfig:
    config = LakehouseConfig.from_env()
    if config.endpoint_url and not _localstack_reachable(config.endpoint_url):
        pytest.fail(
            f"LocalStack is not reachable at {config.endpoint_url}. "
            "Start it with `docker compose up -d --wait` and run `terraform apply`."
        )
    return config


@pytest.fixture(scope="session")
def s3_client(lakehouse_config: LakehouseConfig):
    return get_s3_client(lakehouse_config)


@pytest.fixture(scope="session")
def glue_client(lakehouse_config: LakehouseConfig):
    return get_glue_client(lakehouse_config)


@pytest.fixture(scope="session")
def kms_client(lakehouse_config: LakehouseConfig):
    return get_kms_client(lakehouse_config)


@pytest.fixture(scope="session")
def iam_client(lakehouse_config: LakehouseConfig):
    return get_iam_client(lakehouse_config)
