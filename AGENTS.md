# AGENTS.md

Guidelines for AI coding agents working in `aws-lakehouse-terraform-etl`.

## Architecture & Key Invariants

- **Medallion layers:** `lakehouse-raw` (immutable JSONL/CSV landing zone, partitioned by **ingestion** `dt=YYYY-MM-DD`) → `lakehouse-bronze` (cleaned/deduplicated Parquet + `quarantine/`, partitioned by **business** `dt=YYYY-MM-DD`) → `lakehouse-gold` (star-schema `dim_*`, `fct_orders`, `mart_*` Parquet).
- **Hive partitioning:** Physical Parquet files written under `<table>/dt=YYYY-MM-DD/` must **omit** the `dt` column so Glue/Athena partition projection does not conflict with the file schema.
- **Schema parity:** Every table's explicit PyArrow schema in `src/lakehouse/schemas.py` must stay aligned 1-to-1 (column names, order, and types, timezone-naive `timestamp[us]`) with the corresponding `aws_glue_catalog_table` definition in `terraform/glue.tf`.
- **Zero silent data loss:** Invalid raw records must be routed to `quarantine/{events,orders}` with a `rejection_reason` column instead of being silently dropped. Keep DuckDB raw ingestion typed as `VARCHAR` (`all_varchar = true` for CSV, explicit string column map for JSONL) so malformed values reach quarantine rather than failing parsing.
- **Idempotency:** Partitioned and unpartitioned S3 writers in `src/lakehouse/transform.py` delete existing objects under the target prefix before uploading `part-0000.parquet`. Preserve identical S3 key sets and row counts across repeated runs.
- **LocalStack vs real AWS:**
  - `terraform/providers.tf` switches cleanly via `use_localstack` (`localstack.tfvars` vs `aws.tfvars`). Do not hardcode LocalStack endpoints in resources or Python defaults when `USE_LOCALSTACK=false`.
  - Keep `aws_s3_bucket_policy.deny_insecure_transport` gated behind `var.use_localstack ? {} : ...` because LocalStack's gateway uses plain HTTP.
  - Keep `hashicorp/aws` pinned below `5.70` in `terraform/versions.tf` so `aws_s3_bucket_lifecycle_configuration` does not hang polling `transition_default_minimum_object_size` on LocalStack 3.8.
  - LocalStack Community 3.8 does not include Glue Data Catalog or Athena; `enable_glue_catalog` is `false` in `localstack.tfvars` (`true` by default for real AWS). Validate queries locally with DuckDB and keep real Athena SQL in `sql/athena_queries.sql`.
- **DuckDB 2.x API:** Use `con.sql(query).to_arrow_table()` rather than removed `fetch_arrow_table()` or DB-API `con.execute(...).to_arrow_table()` (which warns about extra copies).

## Repo Map

- `src/lakehouse/config.py` — Environment-driven `LakehouseConfig` (LocalStack vs AWS)
- `src/lakehouse/aws_client.py` — `boto3` session/client factory (STS `assume_role`, SSE-KMS uploads)
- `src/lakehouse/schemas.py` — Explicit PyArrow schemas and validation helpers
- `src/lakehouse/generate.py` — Seeded synthetic generator with duplicates, late arrivals, nulls, invalid rows
- `src/lakehouse/ingest.py` — Uploads raw files to `s3://lakehouse-raw/`
- `src/lakehouse/transform.py` — Pure `transform_raw_files()` (DuckDB + PyArrow) and `run_pipeline()` (S3 I/O)
- `terraform/` — KMS, S3, least-privilege IAM, Glue Catalog tables (partition projection), `.tfvars` templates
- `sql/athena_queries.sql` — Partition-pruned Athena query examples
- `tests/unit/` — Fast tests requiring no Docker
- `tests/integration/` — `@pytest.mark.integration` tests requiring LocalStack + `terraform apply`

## Common Commands

```bash
# POSIX / macOS / Linux
python -m pip install -e ".[dev]"
make up && make run && make test
make test-unit
make lint
make tf-check
```

```powershell
# Windows PowerShell (no make required)
.\.venv\Scripts\ruff.exe check src tests
.\.venv\Scripts\ruff.exe format --check src tests
.\.venv\Scripts\python.exe -m pytest -m "not integration"
terraform fmt -check -recursive terraform
Push-Location terraform; terraform init -backend=false -input=false; terraform validate; Pop-Location
```

## Change Checklists

- **Changing a table schema:** Update `src/lakehouse/schemas.py`, `src/lakehouse/transform.py`, `terraform/glue.tf`, `sql/athena_queries.sql` (if queried), and `tests/unit/test_transform.py` in the same change.
- **Adding a new Gold table:** Also add its S3 prefix (`<table_name>/*`) to `WriteGoldTablePrefixes` in `terraform/iam.tf` and its table assertion in `tests/integration/test_pipeline_e2e.py`.
- **Secrets / local state:** Never commit `terraform/aws.tfvars`, `terraform/backend.tf`, `terraform/override.tf`, `*.tfstate*`, or generated `data/`.

## Verification Before Finishing

Run all applicable checks after edits:
1. `ruff check src tests` and `ruff format --check src tests`
2. `pytest -m "not integration"` (zero warnings expected)
3. `terraform fmt -check -recursive terraform` and `terraform validate` (inside `terraform/`)
4. `pytest -m integration` if Docker/LocalStack is running (note clearly if Docker is unavailable)
