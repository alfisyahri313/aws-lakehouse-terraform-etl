from __future__ import annotations

import os
from datetime import date
from pathlib import Path

import duckdb
import pytest

from lakehouse.config import LakehouseConfig
from lakehouse.generate import generate_dataset
from lakehouse.ingest import ingest_raw_files
from lakehouse.transform import run_pipeline


def _list_keys(s3_client, bucket: str, prefix: str = "") -> list[str]:
    resp = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
    return sorted(obj["Key"] for obj in resp.get("Contents", []))


@pytest.mark.integration
def test_terraform_security_and_glue_catalog(
    lakehouse_config: LakehouseConfig,
    s3_client,
    glue_client,
    kms_client,
    iam_client,
) -> None:
    for bucket in (
        lakehouse_config.raw_bucket,
        lakehouse_config.bronze_bucket,
        lakehouse_config.gold_bucket,
    ):
        enc = s3_client.get_bucket_encryption(Bucket=bucket)
        rule = enc["ServerSideEncryptionConfiguration"]["Rules"][0]
        assert rule["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] == "aws:kms"

        pab = s3_client.get_public_access_block(Bucket=bucket)["PublicAccessBlockConfiguration"]
        assert pab["BlockPublicAcls"] is True
        assert pab["BlockPublicPolicy"] is True
        assert pab["IgnorePublicAcls"] is True
        assert pab["RestrictPublicBuckets"] is True

        ver = s3_client.get_bucket_versioning(Bucket=bucket)
        assert ver["Status"] == "Enabled"

    # KMS alias resolves to a real key.
    if lakehouse_config.kms_key_id:
        meta = kms_client.describe_key(KeyId=lakehouse_config.kms_key_id)["KeyMetadata"]
        assert meta["Enabled"] is True

    # IAM least-privilege role exists with attached policy.
    role_name = f"{lakehouse_config.raw_bucket.removesuffix('lakehouse-raw')}lakehouse-etl-runner"
    role = iam_client.get_role(RoleName=role_name)["Role"]
    assert role["Arn"].endswith(f":role/{role_name}")

    # Glue Data Catalog is available on real AWS and LocalStack Pro (not Community 3.8).
    check_glue = not lakehouse_config.is_localstack or os.getenv(
        "ENABLE_GLUE_TESTS", ""
    ).strip().lower() in {"1", "true", "yes"}
    if check_glue:
        gold_tables = {
            t["Name"]
            for t in glue_client.get_tables(DatabaseName=lakehouse_config.glue_gold_database)[
                "TableList"
            ]
        }
        assert gold_tables == {
            "dim_products",
            "dim_customers",
            "dim_date",
            "fct_orders",
            "mart_daily_revenue",
            "mart_daily_funnel",
        }

        bronze_tables = {
            t["Name"]
            for t in glue_client.get_tables(DatabaseName=lakehouse_config.glue_bronze_database)[
                "TableList"
            ]
        }
        assert bronze_tables == {"events", "orders"}


@pytest.mark.integration
def test_end_to_end_pipeline_partitioning_and_idempotency(
    tmp_path: Path,
    lakehouse_config: LakehouseConfig,
    s3_client,
) -> None:
    raw_dir = tmp_path / "raw"
    gen_stats = generate_dataset(
        output_dir=raw_dir,
        end_date=date(2026, 3, 10),
        days=5,
        seed=42,
        events_per_day=80,
        orders_per_day=25,
    )

    uploaded = ingest_raw_files(input_dir=raw_dir, config=lakehouse_config, s3_client=s3_client)
    assert len(uploaded) == 10  # 5 event JSONL + 5 order CSV

    first_stats = run_pipeline(lakehouse_config, s3_client=s3_client)
    first_bronze_keys = _list_keys(s3_client, lakehouse_config.bronze_bucket)
    first_gold_keys = _list_keys(s3_client, lakehouse_config.gold_bucket)

    # Re-run to verify strict idempotency (identical keys & counts).
    second_stats = run_pipeline(lakehouse_config, s3_client=s3_client)
    second_bronze_keys = _list_keys(s3_client, lakehouse_config.bronze_bucket)
    second_gold_keys = _list_keys(s3_client, lakehouse_config.gold_bucket)

    assert first_stats == second_stats
    assert first_bronze_keys == second_bronze_keys
    assert first_gold_keys == second_gold_keys

    # Hive dt=YYYY-MM-DD partition layout check.
    assert any(
        k.startswith("events/dt=2026-03-10/") and k.endswith(".parquet") for k in first_bronze_keys
    )
    assert any(
        k.startswith("orders/dt=2026-03-10/") and k.endswith(".parquet") for k in first_bronze_keys
    )
    assert any(
        k.startswith("quarantine/events/dt=") and k.endswith(".parquet") for k in first_bronze_keys
    )
    assert any(
        k.startswith("mart_daily_revenue/dt=2026-03-10/") and k.endswith(".parquet")
        for k in first_gold_keys
    )

    # Verify zero silent data loss across raw -> bronze + quarantine + duplicates.
    assert (
        first_stats.raw_event_count
        == first_stats.bronze_event_count
        + first_stats.quarantine_event_count
        + gen_stats.event_duplicates_injected
    )

    # Download a Gold partitioned table and verify DuckDB reads Hive partitions cleanly.
    gold_local = tmp_path / "gold"
    for key in first_gold_keys:
        if key.startswith("mart_daily_revenue/"):
            target = gold_local / key
            target.parent.mkdir(parents=True, exist_ok=True)
            data = s3_client.get_object(Bucket=lakehouse_config.gold_bucket, Key=key)["Body"].read()
            target.write_bytes(data)

    con = duckdb.connect()
    try:
        rows = con.execute(
            f"""
            SELECT dt, ROUND(SUM(net_revenue), 2) AS net_rev
            FROM read_parquet(
                '{(gold_local / "mart_daily_revenue").as_posix()}/**/*.parquet',
                hive_partitioning = true
            )
            WHERE dt >= '2026-03-08'
            GROUP BY dt
            ORDER BY dt
            """
        ).fetchall()
        assert len(rows) >= 1
    finally:
        con.close()
