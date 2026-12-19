resource "aws_glue_catalog_database" "bronze" {
  count       = var.enable_glue_catalog ? 1 : 0
  name        = var.glue_bronze_database_name
  description = "Cleaned, typed, and deduplicated Parquet tables."
}

resource "aws_glue_catalog_database" "gold" {
  count       = var.enable_glue_catalog ? 1 : 0
  name        = var.glue_gold_database_name
  description = "Curated star-schema dimensions, facts, and analytical marts."
}

locals {
  parquet_serde = {
    input_format          = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format         = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
  }

  partitioned_table_params = {
    "classification"              = "parquet"
    "EXTERNAL"                    = "TRUE"
    "parquet.compression"         = "SNAPPY"
    "projection.enabled"          = "true"
    "projection.dt.type"          = "date"
    "projection.dt.format"        = "yyyy-MM-dd"
    "projection.dt.range"         = "2024-01-01,NOW"
    "projection.dt.interval"      = "1"
    "projection.dt.interval.unit" = "DAYS"
  }

  unpartitioned_table_params = {
    "classification"      = "parquet"
    "EXTERNAL"            = "TRUE"
    "parquet.compression" = "SNAPPY"
  }

  bronze_partitioned_tables = {
    events = {
      description = "Deduplicated e-commerce clickstream events partitioned by business event date."
      columns = [
        { name = "event_id", type = "string" },
        { name = "event_ts", type = "timestamp" },
        { name = "ingested_at", type = "timestamp" },
        { name = "user_id", type = "string" },
        { name = "session_id", type = "string" },
        { name = "event_type", type = "string" },
        { name = "product_id", type = "string" },
        { name = "category", type = "string" },
        { name = "device", type = "string" },
        { name = "country", type = "string" },
        { name = "page_url", type = "string" },
      ]
    }
    orders = {
      description = "Deduplicated e-commerce orders partitioned by business order date."
      columns = [
        { name = "order_id", type = "string" },
        { name = "order_ts", type = "timestamp" },
        { name = "updated_at", type = "timestamp" },
        { name = "user_id", type = "string" },
        { name = "product_id", type = "string" },
        { name = "quantity", type = "int" },
        { name = "unit_price", type = "double" },
        { name = "gross_amount", type = "double" },
        { name = "currency", type = "string" },
        { name = "status", type = "string" },
        { name = "promo_code", type = "string" },
        { name = "customer_email", type = "string" },
        { name = "shipping_country", type = "string" },
      ]
    }
  }

  gold_dimension_tables = {
    dim_products = {
      description = "Product dimension derived from bronze events and orders."
      columns = [
        { name = "product_key", type = "string" },
        { name = "product_id", type = "string" },
        { name = "category", type = "string" },
        { name = "avg_unit_price", type = "double" },
      ]
    }
    dim_customers = {
      description = "Customer dimension with lifetime order metrics."
      columns = [
        { name = "customer_key", type = "string" },
        { name = "user_id", type = "string" },
        { name = "first_seen_date", type = "string" },
        { name = "primary_country", type = "string" },
        { name = "lifetime_orders", type = "bigint" },
        { name = "lifetime_revenue", type = "double" },
      ]
    }
    dim_date = {
      description = "Date calendar dimension covering all observed event and order dates."
      columns = [
        { name = "date_key", type = "int" },
        { name = "dt", type = "string" },
        { name = "year", type = "int" },
        { name = "month", type = "int" },
        { name = "day", type = "int" },
        { name = "day_of_week", type = "string" },
        { name = "is_weekend", type = "boolean" },
      ]
    }
  }

  gold_partitioned_tables = {
    fct_orders = {
      description = "Order fact table joined to dimension surrogate keys."
      columns = [
        { name = "order_id", type = "string" },
        { name = "order_ts", type = "timestamp" },
        { name = "customer_key", type = "string" },
        { name = "product_key", type = "string" },
        { name = "date_key", type = "int" },
        { name = "status", type = "string" },
        { name = "quantity", type = "int" },
        { name = "unit_price", type = "double" },
        { name = "gross_amount", type = "double" },
        { name = "has_promo", type = "boolean" },
      ]
    }
    mart_daily_revenue = {
      description = "Daily revenue mart aggregated by product category and shipping country."
      columns = [
        { name = "category", type = "string" },
        { name = "shipping_country", type = "string" },
        { name = "order_count", type = "bigint" },
        { name = "unique_customers", type = "bigint" },
        { name = "units_sold", type = "bigint" },
        { name = "gross_revenue", type = "double" },
        { name = "refunded_revenue", type = "double" },
        { name = "net_revenue", type = "double" },
      ]
    }
    mart_daily_funnel = {
      description = "Daily clickstream conversion funnel mart aggregated by device."
      columns = [
        { name = "device", type = "string" },
        { name = "page_views", type = "bigint" },
        { name = "add_to_carts", type = "bigint" },
        { name = "checkout_starts", type = "bigint" },
        { name = "purchases", type = "bigint" },
        { name = "conversion_rate", type = "double" },
      ]
    }
  }
}

resource "aws_glue_catalog_table" "bronze" {
  for_each = var.enable_glue_catalog ? local.bronze_partitioned_tables : {}

  name          = each.key
  database_name = aws_glue_catalog_database.bronze[0].name
  description   = each.value.description
  table_type    = "EXTERNAL_TABLE"

  parameters = merge(local.partitioned_table_params, {
    "storage.location.template" = "s3://${aws_s3_bucket.lakehouse["bronze"].bucket}/${each.key}/dt=$${dt}/"
  })

  partition_keys {
    name = "dt"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lakehouse["bronze"].bucket}/${each.key}/"
    input_format  = local.parquet_serde.input_format
    output_format = local.parquet_serde.output_format

    ser_de_info {
      name                  = each.key
      serialization_library = local.parquet_serde.serialization_library
    }

    dynamic "columns" {
      for_each = each.value.columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}

resource "aws_glue_catalog_table" "gold_dimensions" {
  for_each = var.enable_glue_catalog ? local.gold_dimension_tables : {}

  name          = each.key
  database_name = aws_glue_catalog_database.gold[0].name
  description   = each.value.description
  table_type    = "EXTERNAL_TABLE"
  parameters    = local.unpartitioned_table_params

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lakehouse["gold"].bucket}/${each.key}/"
    input_format  = local.parquet_serde.input_format
    output_format = local.parquet_serde.output_format

    ser_de_info {
      name                  = each.key
      serialization_library = local.parquet_serde.serialization_library
    }

    dynamic "columns" {
      for_each = each.value.columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}

resource "aws_glue_catalog_table" "gold_partitioned" {
  for_each = var.enable_glue_catalog ? local.gold_partitioned_tables : {}

  name          = each.key
  database_name = aws_glue_catalog_database.gold[0].name
  description   = each.value.description
  table_type    = "EXTERNAL_TABLE"

  parameters = merge(local.partitioned_table_params, {
    "storage.location.template" = "s3://${aws_s3_bucket.lakehouse["gold"].bucket}/${each.key}/dt=$${dt}/"
  })

  partition_keys {
    name = "dt"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.lakehouse["gold"].bucket}/${each.key}/"
    input_format  = local.parquet_serde.input_format
    output_format = local.parquet_serde.output_format

    ser_de_info {
      name                  = each.key
      serialization_library = local.parquet_serde.serialization_library
    }

    dynamic "columns" {
      for_each = each.value.columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}
