"""Medallion ETL using DuckDB SQL + explicit PyArrow schemas + boto3 S3 I/O."""

from __future__ import annotations

import argparse
import io
import json
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from lakehouse.aws_client import get_s3_client, put_object_encrypted
from lakehouse.config import LakehouseConfig
from lakehouse.schemas import (
    BRONZE_EVENTS_SCHEMA,
    BRONZE_ORDERS_SCHEMA,
    DIM_CUSTOMERS_SCHEMA,
    DIM_DATE_SCHEMA,
    DIM_PRODUCTS_SCHEMA,
    FCT_ORDERS_SCHEMA,
    MART_DAILY_FUNNEL_SCHEMA,
    MART_DAILY_REVENUE_SCHEMA,
    QUARANTINE_EVENTS_SCHEMA,
    QUARANTINE_ORDERS_SCHEMA,
    align_and_validate_table,
)


@dataclass(frozen=True)
class MedallionTables:
    """In-memory Arrow tables produced by the pure DuckDB transformation stage."""

    bronze_events: pa.Table
    bronze_orders: pa.Table
    quarantine_events: pa.Table
    quarantine_orders: pa.Table
    dim_products: pa.Table
    dim_customers: pa.Table
    dim_date: pa.Table
    fct_orders: pa.Table
    mart_daily_revenue: pa.Table
    mart_daily_funnel: pa.Table
    raw_event_count: int
    raw_order_count: int


@dataclass(frozen=True)
class TransformStats:
    raw_event_count: int
    bronze_event_count: int
    quarantine_event_count: int
    event_duplicates_removed: int
    raw_order_count: int
    bronze_order_count: int
    quarantine_order_count: int
    order_duplicates_removed: int
    dim_products_count: int
    dim_customers_count: int
    dim_date_count: int
    fct_orders_count: int
    mart_daily_revenue_count: int
    mart_daily_funnel_count: int
    bronze_event_partitions: list[str]
    bronze_order_partitions: list[str]
    gold_partitions: list[str]


def _sql_path_list(paths: list[Path]) -> str:
    escaped = [p.as_posix().replace("'", "''") for p in paths]
    return "[" + ", ".join(f"'{p}'" for p in escaped) + "]"


def transform_raw_files(
    event_paths: list[Path],
    order_paths: list[Path],
) -> MedallionTables:
    """Run raw -> bronze (dedup + quarantine) -> gold (star schema) entirely in DuckDB."""
    if not event_paths:
        raise ValueError("At least one raw event JSONL path is required")
    if not order_paths:
        raise ValueError("At least one raw order CSV path is required")

    con = duckdb.connect(database=":memory:")
    con.execute("SET TimeZone = 'UTC'")

    try:
        # Load raw JSONL with explicit string types so malformed records never fail parsing.
        con.execute(
            f"""
            CREATE TABLE raw_events AS
            SELECT
                NULLIF(TRIM(event_id), '') AS event_id,
                NULLIF(TRIM(event_ts), '') AS event_ts_raw,
                NULLIF(TRIM(ingested_at), '') AS ingested_at_raw,
                NULLIF(TRIM(user_id), '') AS user_id,
                NULLIF(TRIM(session_id), '') AS session_id,
                LOWER(NULLIF(TRIM(event_type), '')) AS event_type,
                NULLIF(TRIM(product_id), '') AS product_id,
                LOWER(NULLIF(TRIM(category), '')) AS category,
                LOWER(NULLIF(TRIM(device), '')) AS device,
                UPPER(NULLIF(TRIM(country), '')) AS country,
                NULLIF(TRIM(page_url), '') AS page_url,
                COALESCE(
                    regexp_extract(filename, 'dt=([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})', 1),
                    'unknown'
                ) AS ingest_dt
            FROM read_json(
                {_sql_path_list(sorted(event_paths))},
                format = 'newline_delimited',
                filename = true,
                columns = {{
                    'event_id': 'VARCHAR',
                    'event_ts': 'VARCHAR',
                    'ingested_at': 'VARCHAR',
                    'user_id': 'VARCHAR',
                    'session_id': 'VARCHAR',
                    'event_type': 'VARCHAR',
                    'product_id': 'VARCHAR',
                    'category': 'VARCHAR',
                    'device': 'VARCHAR',
                    'country': 'VARCHAR',
                    'page_url': 'VARCHAR'
                }}
            )
            """
        )

        # Load raw CSV with all_varchar=true so invalid numbers/timestamps reach quarantine.
        con.execute(
            f"""
            CREATE TABLE raw_orders AS
            SELECT
                NULLIF(TRIM(order_id), '') AS order_id,
                NULLIF(TRIM(order_ts), '') AS order_ts_raw,
                NULLIF(TRIM(updated_at), '') AS updated_at_raw,
                NULLIF(TRIM(user_id), '') AS user_id,
                NULLIF(TRIM(product_id), '') AS product_id,
                NULLIF(TRIM(quantity), '') AS quantity_raw,
                NULLIF(TRIM(unit_price), '') AS unit_price_raw,
                UPPER(COALESCE(NULLIF(TRIM(currency), ''), 'USD')) AS currency,
                LOWER(NULLIF(TRIM(status), '')) AS status,
                UPPER(NULLIF(TRIM(promo_code), '')) AS promo_code,
                LOWER(NULLIF(TRIM(customer_email), '')) AS customer_email,
                UPPER(NULLIF(TRIM(shipping_country), '')) AS shipping_country,
                COALESCE(
                    regexp_extract(filename, 'dt=([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})', 1),
                    'unknown'
                ) AS ingest_dt
            FROM read_csv(
                {_sql_path_list(sorted(order_paths))},
                header = true,
                all_varchar = true,
                filename = true
            )
            """
        )

        raw_event_count = int(con.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0])
        raw_order_count = int(con.execute("SELECT COUNT(*) FROM raw_orders").fetchone()[0])

        # Stage + classify events.
        con.execute(
            """
            CREATE TABLE staged_events AS
            SELECT
                *,
                TRY_CAST(event_ts_raw AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS event_ts,
                TRY_CAST(ingested_at_raw AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS ingested_at,
                CASE
                    WHEN event_id IS NULL THEN 'missing_event_id'
                    WHEN user_id IS NULL THEN 'missing_user_id'
                    WHEN TRY_CAST(event_ts_raw AS TIMESTAMPTZ) IS NULL THEN 'invalid_event_ts'
                    WHEN TRY_CAST(ingested_at_raw AS TIMESTAMPTZ) IS NULL THEN 'invalid_ingested_at'
                    WHEN event_type NOT IN (
                        'page_view', 'add_to_cart', 'checkout_start', 'purchase'
                    )
                        OR event_type IS NULL THEN 'invalid_event_type'
                    WHEN session_id IS NULL THEN 'missing_session_id'
                    WHEN device IS NULL THEN 'missing_device'
                    WHEN page_url IS NULL THEN 'missing_page_url'
                    ELSE NULL
                END AS rejection_reason
            FROM raw_events
            """
        )

        con.execute(
            """
            CREATE TABLE bronze_events AS
            SELECT
                event_id,
                event_ts,
                ingested_at,
                user_id,
                session_id,
                event_type,
                product_id,
                category,
                device,
                country,
                page_url,
                STRFTIME(event_ts, '%Y-%m-%d') AS dt
            FROM staged_events
            WHERE rejection_reason IS NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY event_id
                ORDER BY ingested_at DESC, event_ts DESC
            ) = 1
            ORDER BY dt, event_ts, event_id
            """
        )

        con.execute(
            """
            CREATE TABLE quarantine_events AS
            SELECT
                event_id,
                event_ts_raw AS event_ts,
                ingested_at_raw AS ingested_at,
                user_id,
                event_type,
                rejection_reason,
                ingest_dt AS dt
            FROM staged_events
            WHERE rejection_reason IS NOT NULL
            ORDER BY dt, event_id NULLS LAST
            """
        )

        # Stage + classify orders.
        con.execute(
            """
            CREATE TABLE staged_orders AS
            SELECT
                *,
                TRY_CAST(order_ts_raw AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS order_ts,
                TRY_CAST(updated_at_raw AS TIMESTAMPTZ) AT TIME ZONE 'UTC' AS updated_at,
                TRY_CAST(quantity_raw AS INTEGER) AS quantity,
                TRY_CAST(unit_price_raw AS DOUBLE) AS unit_price,
                CASE
                    WHEN order_id IS NULL THEN 'missing_order_id'
                    WHEN user_id IS NULL THEN 'missing_user_id'
                    WHEN product_id IS NULL THEN 'missing_product_id'
                    WHEN TRY_CAST(order_ts_raw AS TIMESTAMPTZ) IS NULL THEN 'invalid_order_ts'
                    WHEN TRY_CAST(updated_at_raw AS TIMESTAMPTZ) IS NULL THEN 'invalid_updated_at'
                    WHEN TRY_CAST(quantity_raw AS INTEGER) IS NULL
                        OR TRY_CAST(quantity_raw AS INTEGER) <= 0 THEN 'invalid_quantity'
                    WHEN TRY_CAST(unit_price_raw AS DOUBLE) IS NULL
                        OR TRY_CAST(unit_price_raw AS DOUBLE) <= 0 THEN 'invalid_unit_price'
                    WHEN status NOT IN ('completed', 'cancelled', 'refunded')
                        OR status IS NULL THEN 'invalid_status'
                    ELSE NULL
                END AS rejection_reason
            FROM raw_orders
            """
        )

        con.execute(
            """
            CREATE TABLE bronze_orders AS
            SELECT
                order_id,
                order_ts,
                updated_at,
                user_id,
                product_id,
                quantity,
                ROUND(unit_price, 2) AS unit_price,
                ROUND(quantity * unit_price, 2) AS gross_amount,
                currency,
                status,
                promo_code,
                customer_email,
                shipping_country,
                STRFTIME(order_ts, '%Y-%m-%d') AS dt
            FROM staged_orders
            WHERE rejection_reason IS NULL
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY order_id
                ORDER BY updated_at DESC, order_ts DESC
            ) = 1
            ORDER BY dt, order_ts, order_id
            """
        )

        con.execute(
            """
            CREATE TABLE quarantine_orders AS
            SELECT
                order_id,
                order_ts_raw AS order_ts,
                updated_at_raw AS updated_at,
                user_id,
                quantity_raw AS quantity,
                unit_price_raw AS unit_price,
                status,
                rejection_reason,
                ingest_dt AS dt
            FROM staged_orders
            WHERE rejection_reason IS NOT NULL
            ORDER BY dt, order_id NULLS LAST
            """
        )

        # Gold dimensions.
        con.execute(
            """
            CREATE TABLE dim_products AS
            WITH product_categories AS (
                SELECT product_id, category
                FROM bronze_events
                WHERE product_id IS NOT NULL AND category IS NOT NULL
                GROUP BY product_id, category
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY product_id
                    ORDER BY category
                ) = 1
            ),
            all_products AS (
                SELECT product_id FROM product_categories
                UNION
                SELECT product_id FROM bronze_orders
            ),
            price_stats AS (
                SELECT product_id, ROUND(AVG(unit_price), 2) AS avg_unit_price
                FROM bronze_orders
                GROUP BY product_id
            )
            SELECT
                MD5(p.product_id) AS product_key,
                p.product_id,
                COALESCE(c.category, 'unknown') AS category,
                ps.avg_unit_price
            FROM all_products p
            LEFT JOIN product_categories c USING (product_id)
            LEFT JOIN price_stats ps USING (product_id)
            ORDER BY p.product_id
            """
        )

        con.execute(
            """
            CREATE TABLE dim_customers AS
            WITH interactions AS (
                SELECT user_id, dt, country FROM bronze_events
                UNION ALL
                SELECT user_id, dt, shipping_country AS country FROM bronze_orders
            ),
            first_seen AS (
                SELECT user_id, MIN(dt) AS first_seen_date
                FROM interactions
                GROUP BY user_id
            ),
            primary_country AS (
                SELECT user_id, country AS primary_country
                FROM interactions
                WHERE country IS NOT NULL
                GROUP BY user_id, country
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY user_id
                    ORDER BY COUNT(*) DESC, country ASC
                ) = 1
            ),
            order_rollup AS (
                SELECT
                    user_id,
                    COUNT(*) FILTER (WHERE status != 'cancelled')::BIGINT AS lifetime_orders,
                    ROUND(
                        COALESCE(SUM(gross_amount) FILTER (WHERE status = 'completed'), 0.0),
                        2
                    ) AS lifetime_revenue
                FROM bronze_orders
                GROUP BY user_id
            )
            SELECT
                MD5(fs.user_id) AS customer_key,
                fs.user_id,
                fs.first_seen_date,
                pc.primary_country,
                COALESCE(ro.lifetime_orders, 0::BIGINT) AS lifetime_orders,
                COALESCE(ro.lifetime_revenue, 0.0) AS lifetime_revenue
            FROM first_seen fs
            LEFT JOIN primary_country pc USING (user_id)
            LEFT JOIN order_rollup ro USING (user_id)
            ORDER BY fs.user_id
            """
        )

        con.execute(
            """
            CREATE TABLE dim_date AS
            WITH all_dates AS (
                SELECT DISTINCT dt FROM bronze_events
                UNION
                SELECT DISTINCT dt FROM bronze_orders
            )
            SELECT
                CAST(STRFTIME(CAST(dt AS DATE), '%Y%m%d') AS INTEGER) AS date_key,
                dt,
                EXTRACT(YEAR FROM CAST(dt AS DATE))::INTEGER AS year,
                EXTRACT(MONTH FROM CAST(dt AS DATE))::INTEGER AS month,
                EXTRACT(DAY FROM CAST(dt AS DATE))::INTEGER AS day,
                STRFTIME(CAST(dt AS DATE), '%A') AS day_of_week,
                EXTRACT(ISODOW FROM CAST(dt AS DATE)) IN (6, 7) AS is_weekend
            FROM all_dates
            ORDER BY dt
            """
        )

        # Gold fact table & marts.
        con.execute(
            """
            CREATE TABLE fct_orders AS
            SELECT
                o.order_id,
                o.order_ts,
                MD5(o.user_id) AS customer_key,
                MD5(o.product_id) AS product_key,
                CAST(STRFTIME(CAST(o.dt AS DATE), '%Y%m%d') AS INTEGER) AS date_key,
                o.status,
                o.quantity,
                o.unit_price,
                o.gross_amount,
                (o.promo_code IS NOT NULL) AS has_promo,
                o.dt
            FROM bronze_orders o
            ORDER BY o.dt, o.order_ts, o.order_id
            """
        )

        con.execute(
            """
            CREATE TABLE mart_daily_revenue AS
            SELECT
                COALESCE(p.category, 'unknown') AS category,
                COALESCE(o.shipping_country, 'UNKNOWN') AS shipping_country,
                COUNT(*)::BIGINT AS order_count,
                COUNT(DISTINCT o.user_id)::BIGINT AS unique_customers,
                COALESCE(SUM(o.quantity) FILTER (WHERE o.status != 'cancelled'), 0)::BIGINT
                    AS units_sold,
                ROUND(
                    COALESCE(
                        SUM(o.gross_amount) FILTER (WHERE o.status IN ('completed', 'refunded')),
                        0.0
                    ),
                    2
                ) AS gross_revenue,
                ROUND(
                    COALESCE(SUM(o.gross_amount) FILTER (WHERE o.status = 'refunded'), 0.0),
                    2
                ) AS refunded_revenue,
                ROUND(
                    COALESCE(SUM(o.gross_amount) FILTER (WHERE o.status = 'completed'), 0.0),
                    2
                ) AS net_revenue,
                o.dt
            FROM bronze_orders o
            LEFT JOIN dim_products p USING (product_id)
            GROUP BY o.dt, COALESCE(p.category, 'unknown'), COALESCE(o.shipping_country, 'UNKNOWN')
            ORDER BY o.dt, category, shipping_country
            """
        )

        con.execute(
            """
            CREATE TABLE mart_daily_funnel AS
            SELECT
                device,
                COUNT(*) FILTER (WHERE event_type = 'page_view')::BIGINT AS page_views,
                COUNT(*) FILTER (WHERE event_type = 'add_to_cart')::BIGINT AS add_to_carts,
                COUNT(*) FILTER (WHERE event_type = 'checkout_start')::BIGINT AS checkout_starts,
                COUNT(*) FILTER (WHERE event_type = 'purchase')::BIGINT AS purchases,
                ROUND(
                    COALESCE(
                        COUNT(*) FILTER (WHERE event_type = 'purchase')::DOUBLE
                        / NULLIF(COUNT(*) FILTER (WHERE event_type = 'page_view')::DOUBLE, 0.0),
                        0.0
                    ),
                    4
                ) AS conversion_rate,
                dt
            FROM bronze_events
            GROUP BY dt, device
            ORDER BY dt, device
            """
        )

        def fetch(table_name: str, schema: pa.Schema) -> pa.Table:
            arrow_table = con.sql(f"SELECT * FROM {table_name}").to_arrow_table()
            return align_and_validate_table(arrow_table, schema, table_name)

        return MedallionTables(
            bronze_events=fetch("bronze_events", BRONZE_EVENTS_SCHEMA),
            bronze_orders=fetch("bronze_orders", BRONZE_ORDERS_SCHEMA),
            quarantine_events=fetch("quarantine_events", QUARANTINE_EVENTS_SCHEMA),
            quarantine_orders=fetch("quarantine_orders", QUARANTINE_ORDERS_SCHEMA),
            dim_products=fetch("dim_products", DIM_PRODUCTS_SCHEMA),
            dim_customers=fetch("dim_customers", DIM_CUSTOMERS_SCHEMA),
            dim_date=fetch("dim_date", DIM_DATE_SCHEMA),
            fct_orders=fetch("fct_orders", FCT_ORDERS_SCHEMA),
            mart_daily_revenue=fetch("mart_daily_revenue", MART_DAILY_REVENUE_SCHEMA),
            mart_daily_funnel=fetch("mart_daily_funnel", MART_DAILY_FUNNEL_SCHEMA),
            raw_event_count=raw_event_count,
            raw_order_count=raw_order_count,
        )
    finally:
        con.close()


def _table_to_parquet_bytes(table: pa.Table) -> bytes:
    buf = io.BytesIO()
    pq.write_table(
        table,
        buf,
        compression="snappy",
        coerce_timestamps="us",
        use_dictionary=True,
    )
    return buf.getvalue()


def _list_s3_keys(s3_client: Any, bucket: str, prefix: str) -> list[str]:
    paginator = s3_client.get_paginator("list_objects_v2")
    keys: list[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return sorted(keys)


def _delete_s3_prefix(s3_client: Any, bucket: str, prefix: str) -> None:
    keys = _list_s3_keys(s3_client, bucket, prefix)
    if not keys:
        return
    for start in range(0, len(keys), 1000):
        batch = [{"Key": k} for k in keys[start : start + 1000]]
        s3_client.delete_objects(Bucket=bucket, Delete={"Objects": batch})


def _write_unpartitioned_to_s3(
    s3_client: Any,
    *,
    bucket: str,
    table_prefix: str,
    table: pa.Table,
    kms_key_id: str | None,
) -> None:
    prefix = f"{table_prefix}/"
    _delete_s3_prefix(s3_client, bucket, prefix)
    put_object_encrypted(
        s3_client,
        bucket=bucket,
        key=f"{prefix}part-0000.parquet",
        body=_table_to_parquet_bytes(table),
        content_type="application/octet-stream",
        kms_key_id=kms_key_id,
    )


def _write_partitioned_to_s3(
    s3_client: Any,
    *,
    bucket: str,
    table_prefix: str,
    table: pa.Table,
    kms_key_id: str | None,
    partition_col: str = "dt",
) -> list[str]:
    """Write Hive-partitioned Parquet files, omitting the partition column from file bodies."""
    if table.num_rows == 0:
        return []

    partitions = sorted({str(v) for v in table.column(partition_col).to_pylist()})
    dt_index = table.schema.get_field_index(partition_col)

    for dt in partitions:
        mask = pc.equal(table.column(partition_col), dt)
        part_table = table.filter(mask).remove_column(dt_index)
        part_prefix = f"{table_prefix}/{partition_col}={dt}/"
        _delete_s3_prefix(s3_client, bucket, part_prefix)
        put_object_encrypted(
            s3_client,
            bucket=bucket,
            key=f"{part_prefix}part-0000.parquet",
            body=_table_to_parquet_bytes(part_table),
            content_type="application/octet-stream",
            kms_key_id=kms_key_id,
        )

    return partitions


def download_raw_from_s3(
    s3_client: Any,
    raw_bucket: str,
    dest_dir: Path,
) -> tuple[list[Path], list[Path]]:
    """Download raw events JSONL and orders CSV files from S3 preserving dt= partition paths."""
    event_keys = [
        k for k in _list_s3_keys(s3_client, raw_bucket, "events/") if k.endswith(".jsonl")
    ]
    order_keys = [k for k in _list_s3_keys(s3_client, raw_bucket, "orders/") if k.endswith(".csv")]

    event_paths: list[Path] = []
    for key in event_keys:
        local_path = dest_dir / key
        local_path.parent.mkdir(parents=True, exist_ok=True)
        body = s3_client.get_object(Bucket=raw_bucket, Key=key)["Body"].read()
        local_path.write_bytes(body)
        event_paths.append(local_path)

    order_paths: list[Path] = []
    for key in order_keys:
        local_path = dest_dir / key
        local_path.parent.mkdir(parents=True, exist_ok=True)
        body = s3_client.get_object(Bucket=raw_bucket, Key=key)["Body"].read()
        local_path.write_bytes(body)
        order_paths.append(local_path)

    return event_paths, order_paths


def run_pipeline(
    config: LakehouseConfig,
    *,
    s3_client: Any | None = None,
) -> TransformStats:
    """Execute full idempotent S3 raw -> bronze -> gold medallion ETL."""
    client = s3_client or get_s3_client(config)

    with tempfile.TemporaryDirectory(prefix="lakehouse_etl_") as tmp:
        event_paths, order_paths = download_raw_from_s3(client, config.raw_bucket, Path(tmp))
        tables = transform_raw_files(event_paths, order_paths)

    bronze_event_parts = _write_partitioned_to_s3(
        client,
        bucket=config.bronze_bucket,
        table_prefix="events",
        table=tables.bronze_events,
        kms_key_id=config.kms_key_id,
    )
    bronze_order_parts = _write_partitioned_to_s3(
        client,
        bucket=config.bronze_bucket,
        table_prefix="orders",
        table=tables.bronze_orders,
        kms_key_id=config.kms_key_id,
    )
    _write_partitioned_to_s3(
        client,
        bucket=config.bronze_bucket,
        table_prefix="quarantine/events",
        table=tables.quarantine_events,
        kms_key_id=config.kms_key_id,
    )
    _write_partitioned_to_s3(
        client,
        bucket=config.bronze_bucket,
        table_prefix="quarantine/orders",
        table=tables.quarantine_orders,
        kms_key_id=config.kms_key_id,
    )

    _write_unpartitioned_to_s3(
        client,
        bucket=config.gold_bucket,
        table_prefix="dim_products",
        table=tables.dim_products,
        kms_key_id=config.kms_key_id,
    )
    _write_unpartitioned_to_s3(
        client,
        bucket=config.gold_bucket,
        table_prefix="dim_customers",
        table=tables.dim_customers,
        kms_key_id=config.kms_key_id,
    )
    _write_unpartitioned_to_s3(
        client,
        bucket=config.gold_bucket,
        table_prefix="dim_date",
        table=tables.dim_date,
        kms_key_id=config.kms_key_id,
    )

    fct_parts = _write_partitioned_to_s3(
        client,
        bucket=config.gold_bucket,
        table_prefix="fct_orders",
        table=tables.fct_orders,
        kms_key_id=config.kms_key_id,
    )
    _write_partitioned_to_s3(
        client,
        bucket=config.gold_bucket,
        table_prefix="mart_daily_revenue",
        table=tables.mart_daily_revenue,
        kms_key_id=config.kms_key_id,
    )
    _write_partitioned_to_s3(
        client,
        bucket=config.gold_bucket,
        table_prefix="mart_daily_funnel",
        table=tables.mart_daily_funnel,
        kms_key_id=config.kms_key_id,
    )

    event_dups = (
        tables.raw_event_count - tables.bronze_events.num_rows - tables.quarantine_events.num_rows
    )
    order_dups = (
        tables.raw_order_count - tables.bronze_orders.num_rows - tables.quarantine_orders.num_rows
    )

    return TransformStats(
        raw_event_count=tables.raw_event_count,
        bronze_event_count=tables.bronze_events.num_rows,
        quarantine_event_count=tables.quarantine_events.num_rows,
        event_duplicates_removed=event_dups,
        raw_order_count=tables.raw_order_count,
        bronze_order_count=tables.bronze_orders.num_rows,
        quarantine_order_count=tables.quarantine_orders.num_rows,
        order_duplicates_removed=order_dups,
        dim_products_count=tables.dim_products.num_rows,
        dim_customers_count=tables.dim_customers.num_rows,
        dim_date_count=tables.dim_date.num_rows,
        fct_orders_count=tables.fct_orders.num_rows,
        mart_daily_revenue_count=tables.mart_daily_revenue.num_rows,
        mart_daily_funnel_count=tables.mart_daily_funnel.num_rows,
        bronze_event_partitions=bronze_event_parts,
        bronze_order_partitions=bronze_order_parts,
        gold_partitions=fct_parts,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Bronze & Gold Medallion ETL on S3.")
    parser.parse_args()

    config = LakehouseConfig.from_env()
    stats = run_pipeline(config)
    print(json.dumps(stats.__dict__, indent=2))


if __name__ == "__main__":
    main()
