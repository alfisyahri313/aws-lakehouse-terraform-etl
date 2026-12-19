from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path

from lakehouse.generate import ORDER_CSV_FIELDS, generate_dataset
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
    validate_table_schema,
)
from lakehouse.transform import transform_raw_files


def _write_events(path: Path, rows: list[dict[str, object]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")
    return path


def _write_orders(path: Path, rows: list[dict[str, object]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=ORDER_CSV_FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if v is None else v) for k, v in row.items()})
    return path


def test_deduplication_late_arriving_and_quarantine(tmp_path: Path) -> None:
    events_path = _write_events(
        tmp_path / "events" / "dt=2026-03-10" / "events.jsonl",
        [
            {
                "event_id": "evt_1",
                "event_ts": "2026-03-08T10:00:00Z",  # late arriving by 2 days
                "ingested_at": "2026-03-10T01:00:00Z",
                "user_id": "u1",
                "session_id": "s1",
                "event_type": "page_view",
                "product_id": "p1",
                "category": "electronics",
                "device": "desktop",
                "country": "us",
                "page_url": "https://shop.example.com/electronics/p1",
            },
            {
                "event_id": "evt_1",  # newer duplicate
                "event_ts": "2026-03-08T10:00:00Z",
                "ingested_at": "2026-03-10T05:00:00Z",
                "user_id": "u1",
                "session_id": "s1",
                "event_type": "purchase",
                "product_id": "p1",
                "category": "electronics",
                "device": "desktop",
                "country": "US",
                "page_url": "https://shop.example.com/electronics/p1",
            },
            {
                "event_id": None,  # invalid -> quarantine
                "event_ts": "2026-03-10T00:00:00Z",
                "ingested_at": "2026-03-10T00:01:00Z",
                "user_id": "u1",
                "session_id": "s2",
                "event_type": "page_view",
                "product_id": "p1",
                "category": "electronics",
                "device": "mobile",
                "country": None,
                "page_url": "https://shop.example.com/electronics/p1",
            },
        ],
    )

    orders_path = _write_orders(
        tmp_path / "orders" / "dt=2026-03-10" / "orders.csv",
        [
            {
                "order_id": "ord_1",
                "order_ts": "2026-03-08T12:00:00Z",  # late arriving by 2 days
                "updated_at": "2026-03-08T12:05:00Z",
                "user_id": "u1",
                "product_id": "p1",
                "quantity": 2,
                "unit_price": "50.00",
                "currency": "usd",
                "status": "completed",
                "promo_code": "welcome10",
                "customer_email": "User@Example.COM ",
                "shipping_country": "us",
            },
            {
                "order_id": "ord_1",  # newer update flips completed -> refunded
                "order_ts": "2026-03-08T12:00:00Z",
                "updated_at": "2026-03-10T08:00:00Z",
                "user_id": "u1",
                "product_id": "p1",
                "quantity": 2,
                "unit_price": "50.00",
                "currency": "USD",
                "status": "refunded",
                "promo_code": "welcome10",
                "customer_email": "user@example.com",
                "shipping_country": "US",
            },
            {
                "order_id": "ord_bad",
                "order_ts": "2026-03-10T09:00:00Z",
                "updated_at": "2026-03-10T09:01:00Z",
                "user_id": "u1",
                "product_id": "p1",
                "quantity": -1,  # invalid -> quarantine
                "unit_price": "50.00",
                "currency": "USD",
                "status": "completed",
                "promo_code": None,
                "customer_email": None,
                "shipping_country": "US",
            },
        ],
    )

    result = transform_raw_files([events_path], [orders_path])

    # Event dedup kept latest ingested_at and routed partition to business date 2026-03-08.
    assert result.bronze_events.num_rows == 1
    assert result.bronze_events.column("event_type").to_pylist() == ["purchase"]
    assert result.bronze_events.column("dt").to_pylist() == ["2026-03-08"]
    assert result.quarantine_events.num_rows == 1
    assert result.quarantine_events.column("rejection_reason").to_pylist() == ["missing_event_id"]

    # Order dedup kept latest updated_at (refunded), normalized fields, and computed gross_amount.
    assert result.bronze_orders.num_rows == 1
    order_row = result.bronze_orders.to_pylist()[0]
    assert order_row["status"] == "refunded"
    assert order_row["gross_amount"] == 100.0
    assert order_row["currency"] == "USD"
    assert order_row["promo_code"] == "WELCOME10"
    assert order_row["customer_email"] == "user@example.com"
    assert order_row["shipping_country"] == "US"
    assert order_row["dt"] == "2026-03-08"
    assert result.quarantine_orders.num_rows == 1
    assert result.quarantine_orders.column("rejection_reason").to_pylist() == ["invalid_quantity"]

    # Revenue mart tracks refunded vs net revenue accurately.
    rev_row = result.mart_daily_revenue.to_pylist()[0]
    assert rev_row["gross_revenue"] == 100.0
    assert rev_row["refunded_revenue"] == 100.0
    assert rev_row["net_revenue"] == 0.0
    assert rev_row["dt"] == "2026-03-08"


def test_full_generated_dataset_schemas_and_accounting(tmp_path: Path) -> None:
    stats = generate_dataset(
        output_dir=tmp_path,
        end_date=date(2026, 3, 10),
        days=5,
        seed=42,
        events_per_day=80,
        orders_per_day=25,
    )
    event_paths = sorted((tmp_path / "events").rglob("*.jsonl"))
    order_paths = sorted((tmp_path / "orders").rglob("*.csv"))

    tables = transform_raw_files(event_paths, order_paths)

    validate_table_schema(tables.bronze_events, BRONZE_EVENTS_SCHEMA, "bronze_events")
    validate_table_schema(tables.bronze_orders, BRONZE_ORDERS_SCHEMA, "bronze_orders")
    validate_table_schema(tables.quarantine_events, QUARANTINE_EVENTS_SCHEMA, "quarantine_events")
    validate_table_schema(tables.quarantine_orders, QUARANTINE_ORDERS_SCHEMA, "quarantine_orders")
    validate_table_schema(tables.dim_products, DIM_PRODUCTS_SCHEMA, "dim_products")
    validate_table_schema(tables.dim_customers, DIM_CUSTOMERS_SCHEMA, "dim_customers")
    validate_table_schema(tables.dim_date, DIM_DATE_SCHEMA, "dim_date")
    validate_table_schema(tables.fct_orders, FCT_ORDERS_SCHEMA, "fct_orders")
    validate_table_schema(
        tables.mart_daily_revenue, MART_DAILY_REVENUE_SCHEMA, "mart_daily_revenue"
    )
    validate_table_schema(tables.mart_daily_funnel, MART_DAILY_FUNNEL_SCHEMA, "mart_daily_funnel")

    # Zero silent data loss: raw == bronze + quarantine + injected duplicates.
    assert (
        tables.raw_event_count
        == tables.bronze_events.num_rows
        + tables.quarantine_events.num_rows
        + stats.event_duplicates_injected
    )
    assert (
        tables.raw_order_count
        == tables.bronze_orders.num_rows
        + tables.quarantine_orders.num_rows
        + stats.order_duplicates_injected
    )

    # Unique primary keys in bronze tables.
    event_ids = tables.bronze_events.column("event_id").to_pylist()
    order_ids = tables.bronze_orders.column("order_id").to_pylist()
    assert len(event_ids) == len(set(event_ids))
    assert len(order_ids) == len(set(order_ids))

    # Fact table preserves exact order count and total gross amount.
    assert tables.fct_orders.num_rows == tables.bronze_orders.num_rows
    bronze_gross = round(sum(tables.bronze_orders.column("gross_amount").to_pylist()), 2)
    fct_gross = round(sum(tables.fct_orders.column("gross_amount").to_pylist()), 2)
    assert bronze_gross == fct_gross
