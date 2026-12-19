"""Explicit PyArrow schemas aligned with Glue Data Catalog table definitions."""

from __future__ import annotations

import pyarrow as pa


class SchemaValidationError(ValueError):
    """Raised when a transformed table does not match its expected Arrow schema."""


# Hive/Athena Parquet tables expect timezone-naive UTC timestamps stored as microseconds.
TS_MICROS = pa.timestamp("us")

BRONZE_EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("event_ts", TS_MICROS, nullable=False),
        pa.field("ingested_at", TS_MICROS, nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("session_id", pa.string(), nullable=False),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("product_id", pa.string(), nullable=True),
        pa.field("category", pa.string(), nullable=True),
        pa.field("device", pa.string(), nullable=False),
        pa.field("country", pa.string(), nullable=True),
        pa.field("page_url", pa.string(), nullable=False),
        pa.field("dt", pa.string(), nullable=False),
    ]
)

BRONZE_ORDERS_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string(), nullable=False),
        pa.field("order_ts", TS_MICROS, nullable=False),
        pa.field("updated_at", TS_MICROS, nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("product_id", pa.string(), nullable=False),
        pa.field("quantity", pa.int32(), nullable=False),
        pa.field("unit_price", pa.float64(), nullable=False),
        pa.field("gross_amount", pa.float64(), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("promo_code", pa.string(), nullable=True),
        pa.field("customer_email", pa.string(), nullable=True),
        pa.field("shipping_country", pa.string(), nullable=True),
        pa.field("dt", pa.string(), nullable=False),
    ]
)

QUARANTINE_EVENTS_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=True),
        pa.field("event_ts", pa.string(), nullable=True),
        pa.field("ingested_at", pa.string(), nullable=True),
        pa.field("user_id", pa.string(), nullable=True),
        pa.field("event_type", pa.string(), nullable=True),
        pa.field("rejection_reason", pa.string(), nullable=False),
        pa.field("dt", pa.string(), nullable=False),
    ]
)

QUARANTINE_ORDERS_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string(), nullable=True),
        pa.field("order_ts", pa.string(), nullable=True),
        pa.field("updated_at", pa.string(), nullable=True),
        pa.field("user_id", pa.string(), nullable=True),
        pa.field("quantity", pa.string(), nullable=True),
        pa.field("unit_price", pa.string(), nullable=True),
        pa.field("status", pa.string(), nullable=True),
        pa.field("rejection_reason", pa.string(), nullable=False),
        pa.field("dt", pa.string(), nullable=False),
    ]
)

DIM_PRODUCTS_SCHEMA = pa.schema(
    [
        pa.field("product_key", pa.string(), nullable=False),
        pa.field("product_id", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("avg_unit_price", pa.float64(), nullable=True),
    ]
)

DIM_CUSTOMERS_SCHEMA = pa.schema(
    [
        pa.field("customer_key", pa.string(), nullable=False),
        pa.field("user_id", pa.string(), nullable=False),
        pa.field("first_seen_date", pa.string(), nullable=False),
        pa.field("primary_country", pa.string(), nullable=True),
        pa.field("lifetime_orders", pa.int64(), nullable=False),
        pa.field("lifetime_revenue", pa.float64(), nullable=False),
    ]
)

DIM_DATE_SCHEMA = pa.schema(
    [
        pa.field("date_key", pa.int32(), nullable=False),
        pa.field("dt", pa.string(), nullable=False),
        pa.field("year", pa.int32(), nullable=False),
        pa.field("month", pa.int32(), nullable=False),
        pa.field("day", pa.int32(), nullable=False),
        pa.field("day_of_week", pa.string(), nullable=False),
        pa.field("is_weekend", pa.bool_(), nullable=False),
    ]
)

FCT_ORDERS_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string(), nullable=False),
        pa.field("order_ts", TS_MICROS, nullable=False),
        pa.field("customer_key", pa.string(), nullable=False),
        pa.field("product_key", pa.string(), nullable=False),
        pa.field("date_key", pa.int32(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("quantity", pa.int32(), nullable=False),
        pa.field("unit_price", pa.float64(), nullable=False),
        pa.field("gross_amount", pa.float64(), nullable=False),
        pa.field("has_promo", pa.bool_(), nullable=False),
        pa.field("dt", pa.string(), nullable=False),
    ]
)

MART_DAILY_REVENUE_SCHEMA = pa.schema(
    [
        pa.field("category", pa.string(), nullable=False),
        pa.field("shipping_country", pa.string(), nullable=False),
        pa.field("order_count", pa.int64(), nullable=False),
        pa.field("unique_customers", pa.int64(), nullable=False),
        pa.field("units_sold", pa.int64(), nullable=False),
        pa.field("gross_revenue", pa.float64(), nullable=False),
        pa.field("refunded_revenue", pa.float64(), nullable=False),
        pa.field("net_revenue", pa.float64(), nullable=False),
        pa.field("dt", pa.string(), nullable=False),
    ]
)

MART_DAILY_FUNNEL_SCHEMA = pa.schema(
    [
        pa.field("device", pa.string(), nullable=False),
        pa.field("page_views", pa.int64(), nullable=False),
        pa.field("add_to_carts", pa.int64(), nullable=False),
        pa.field("checkout_starts", pa.int64(), nullable=False),
        pa.field("purchases", pa.int64(), nullable=False),
        pa.field("conversion_rate", pa.float64(), nullable=False),
        pa.field("dt", pa.string(), nullable=False),
    ]
)


def align_and_validate_table(
    table: pa.Table,
    expected_schema: pa.Schema,
    table_name: str,
) -> pa.Table:
    """Reorder/cast table columns to expected_schema and verify non-null constraints."""
    expected_names = expected_schema.names
    actual_names = table.column_names
    if set(actual_names) != set(expected_names):
        missing = sorted(set(expected_names) - set(actual_names))
        extra = sorted(set(actual_names) - set(expected_names))
        raise SchemaValidationError(
            f"{table_name}: column mismatch (missing={missing}, extra={extra})"
        )

    reordered = table.select(expected_names)
    for field in expected_schema:
        if not field.nullable and reordered.column(field.name).null_count > 0:
            raise SchemaValidationError(
                f"{table_name}: non-nullable column '{field.name}' contains nulls"
            )

    try:
        casted = reordered.cast(expected_schema, safe=True)
    except (pa.ArrowInvalid, pa.ArrowNotImplementedError) as exc:
        raise SchemaValidationError(f"{table_name}: failed to cast schema: {exc}") from exc

    return casted


def validate_table_schema(
    table: pa.Table,
    expected_schema: pa.Schema,
    table_name: str,
) -> None:
    """Assert exact column names, types, order, and nullability constraints."""
    if table.column_names != expected_schema.names:
        raise SchemaValidationError(
            f"{table_name}: expected columns {expected_schema.names}, got {table.column_names}"
        )
    for field in expected_schema:
        actual_type = table.schema.field(field.name).type
        if actual_type != field.type:
            raise SchemaValidationError(
                f"{table_name}: column '{field.name}' expected {field.type}, got {actual_type}"
            )
        if not field.nullable and table.column(field.name).null_count > 0:
            raise SchemaValidationError(
                f"{table_name}: non-nullable column '{field.name}' contains nulls"
            )
