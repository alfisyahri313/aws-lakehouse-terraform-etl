from __future__ import annotations

import pyarrow as pa
import pytest

from lakehouse.schemas import (
    DIM_PRODUCTS_SCHEMA,
    SchemaValidationError,
    align_and_validate_table,
    validate_table_schema,
)


def test_align_and_validate_reorders_and_casts() -> None:
    table = pa.table(
        {
            "category": ["electronics"],
            "avg_unit_price": [99],
            "product_id": ["prod_001"],
            "product_key": ["abc123"],
        }
    )

    aligned = align_and_validate_table(table, DIM_PRODUCTS_SCHEMA, "dim_products")
    validate_table_schema(aligned, DIM_PRODUCTS_SCHEMA, "dim_products")
    assert aligned.column_names == ["product_key", "product_id", "category", "avg_unit_price"]
    assert aligned.schema.field("avg_unit_price").type == pa.float64()


def test_align_and_validate_rejects_missing_column() -> None:
    table = pa.table({"product_key": ["abc123"], "product_id": ["prod_001"]})

    with pytest.raises(SchemaValidationError, match="column mismatch"):
        align_and_validate_table(table, DIM_PRODUCTS_SCHEMA, "dim_products")


def test_align_and_validate_rejects_null_in_non_nullable_column() -> None:
    table = pa.table(
        {
            "product_key": [None],
            "product_id": ["prod_001"],
            "category": ["electronics"],
            "avg_unit_price": [10.0],
        }
    )

    with pytest.raises(SchemaValidationError, match="non-nullable"):
        align_and_validate_table(table, DIM_PRODUCTS_SCHEMA, "dim_products")
