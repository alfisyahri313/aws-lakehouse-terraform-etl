# aws-lakehouse-terraform-etl

A local-first **AWS S3 Medallion Lakehouse** portfolio project demonstrating core AWS Data Engineering fundamentals—S3 tiering & encryption, KMS customer-managed keys, IAM least privilege, Glue Data Catalog with Athena partition projection, Python ETL (`boto3` + `duckdb` + `pyarrow`), Terraform IaC, automated testing, and GitHub Actions CI—running locally against **LocalStack (Docker)** at **$0 AWS cost**.

## Architecture

```mermaid
flowchart LR
    Gen["Python Generator<br/>(Seeded E-Commerce)<br/>+ Dups / Late / Nulls"] --> Ingest["Ingest Job<br/>(boto3, SSE-KMS)"]
    Ingest --> Raw["s3://lakehouse-raw/<br/>JSONL & CSV<br/>dt=YYYY-MM-DD (ingest)"]

    Raw --> ETL["Transform Job<br/>(DuckDB + PyArrow)<br/>Dedup · Cast · Quarantine"]
    ETL --> Bronze["s3://lakehouse-bronze/<br/>Cleaned Parquet<br/>dt=YYYY-MM-DD (business)"]
    ETL --> Quarantine["s3://lakehouse-bronze/quarantine/<br/>Rejected Rows + Reason"]

    Bronze --> Gold["s3://lakehouse-gold/<br/>Star Schema Parquet<br/>dim_* · fct_orders · mart_*"]

    Gold --> Glue["Glue Data Catalog<br/>(Partition Projection)"]
    Bronze --> Glue
    Glue --> Athena["Amazon Athena SQL<br/>(sql/athena_queries.sql)"]

    KMS["AWS KMS CMK<br/>(Rotation Enabled)"] -.-> Raw
    KMS -.-> Bronze
    KMS -.-> Gold
    IAM["IAM Least-Privilege<br/>ETL Runner Role"] -.-> Ingest
    IAM -.-> ETL
```

> **Medallion naming note:** `lakehouse-raw` acts as the immutable landing zone, `lakehouse-bronze` holds cleaned/deduplicated Parquet (what some teams call Silver), and `lakehouse-gold` stores curated star-schema dimensions, facts, and marts.

---

## Quickstart

### Prerequisites
- Docker Desktop / Docker Engine
- Terraform >= 1.6
- Python >= 3.11
- `make` (optional—Windows PowerShell commands are below)

### One-command workflow (macOS / Linux / WSL)

```bash
python -m pip install -e ".[dev]"
make up && make run && make test
```

What each step does:
1. `make up` — Starts LocalStack (`s3`, `kms`, `iam`, `sts`) and waits for `/_localstack/health`.
2. `make run` — Runs `terraform init`, `terraform apply -var-file=localstack.tfvars`, generates deterministic e-commerce data (`--seed 42`), uploads raw JSONL/CSV partitions to `s3://lakehouse-raw/`, and executes the idempotent DuckDB/PyArrow ETL into `lakehouse-bronze` and `lakehouse-gold`.
3. `make test` — Runs both unit tests and LocalStack end-to-end integration tests.

To tear down:
```bash
make down
```

### Windows PowerShell equivalent

```powershell
python -m pip install -e ".[dev]"
docker compose up -d --wait
Push-Location terraform
terraform init
terraform apply -auto-approve "-var-file=localstack.tfvars"
Pop-Location
python -m lakehouse.generate --seed 42 --end-date 2026-03-10 --days 5 --output-dir data/raw
python -m lakehouse.ingest --input-dir data/raw
python -m lakehouse.transform
python -m pytest
```

### Unit tests only (no Docker required)

```bash
python -m pytest -m "not integration"
```

---

## Data Edge Cases Handled

The synthetic generator (`src/lakehouse/generate.py`) deterministically injects realistic pipeline hazards:

| Edge Case | How It's Injected | How the ETL Handles It |
| :--- | :--- | :--- |
| **Duplicates & Late Updates** | Replayed `event_id` rows with newer `ingested_at`; updated `order_id` rows (e.g., `completed` → `refunded`) with newer `updated_at` | DuckDB `QUALIFY ROW_NUMBER() ... = 1` keeps the latest record per primary key |
| **Late-Arriving Records** | Events and orders arriving 1–3 days after their business timestamp | Raw is partitioned by **ingestion date**; Bronze & Gold are re-partitioned by **business date (`dt`)** |
| **Nullable Optional Fields** | Null `country`, `promo_code`, `customer_email`, `shipping_country` | Allowed in explicit PyArrow schemas; normalized (`UPPER`/`LOWER`/`TRIM`) or coalesced (`'UNKNOWN'`) in revenue marts |
| **Malformed Records** | Missing `event_id`/`order_id`, negative `quantity`, invalid `event_type` | Routed to `s3://lakehouse-bronze/quarantine/` with `rejection_reason` — zero silent data loss |
| **Rerun Idempotency** | Repeated `make transform` or `make ingest` runs | Overwrites target `dt=` partition prefixes cleanly so S3 keys and row counts remain identical |

---

## Security & AWS Fundamentals (Terraform)

All infrastructure lives in `terraform/`:

- **`kms.tf`** — Customer-managed KMS key with automatic annual rotation and account/S3-scoped key policy.
- **`s3.tf`** — `lakehouse-raw`, `lakehouse-bronze`, `lakehouse-gold` with versioning, all 4 Public Access Block settings enabled, `BucketOwnerEnforced`, SSE-KMS (`bucket_key_enabled = true`), lifecycle tiering (`STANDARD_IA` / `GLACIER` + incomplete multipart cleanup), and TLS-only bucket policy when `use_localstack = false` (skipped locally because LocalStack's gateway uses HTTP).
- **`iam.tf`** — Least-privilege ETL runner role scoped strictly to required S3 prefixes, the lakehouse KMS key ARN, and the project Glue databases/tables.
- **`glue.tf`** — `lakehouse_bronze` and `lakehouse_gold` external Parquet tables with **Athena Partition Projection** enabled on `dt`, removing the need for `MSCK REPAIR TABLE`.

---

## Glue Data Catalog & Athena Queries (LocalStack Note)

LocalStack Community 3.8 ($0) emulates `s3`, `kms`, `iam`, and `sts`; **Glue Data Catalog** and **Amazon Athena** require LocalStack Pro or real AWS. Accordingly:
1. Terraform defines the full Glue databases and partitioned Parquet tables in [`terraform/glue.tf`](terraform/glue.tf), gated by `enable_glue_catalog` (`false` in `localstack.tfvars`, `true` by default for real AWS).
2. Partition-pruned **Athena SQL** queries live in [`sql/athena_queries.sql`](sql/athena_queries.sql) ready to run on real AWS Athena.
3. The integration test suite verifies Hive-partitioned Parquet readability and partition pruning locally using **DuckDB**.

---

## Switching from LocalStack to Real AWS

No code or Terraform resource changes are required:

1. Copy the AWS templates (both target files are gitignored):
   ```bash
   cp terraform/aws.tfvars.example terraform/aws.tfvars
   cp terraform/backend.tf.example terraform/backend.tf
   ```
2. Set a globally unique `bucket_prefix` in `terraform/aws.tfvars` (e.g., `"your-org-dev-"`).
3. Configure your remote state bucket/lock table in `terraform/backend.tf`.
4. Provision infrastructure:
   ```bash
   cd terraform && terraform init && terraform apply -var-file=aws.tfvars
   ```
5. Run the ETL against real AWS (optionally assuming the provisioned ETL role):
   ```bash
   export USE_LOCALSTACK=false
   export AWS_REGION=us-east-1
   export RAW_BUCKET=your-org-dev-lakehouse-raw
   export BRONZE_BUCKET=your-org-dev-lakehouse-bronze
   export GOLD_BUCKET=your-org-dev-lakehouse-gold
   export KMS_KEY_ID=alias/your-org-dev-lakehouse-data
   export ETL_ROLE_ARN=$(terraform -chdir=terraform output -raw etl_runner_role_arn)

   python -m lakehouse.ingest --input-dir data/raw
   python -m lakehouse.transform
   ```

---

## GCP-to-AWS Mental Model Mapping

For engineers coming from Google Cloud Platform, here is how each concept maps cleanly to AWS in this repository:

| Concept | GCP | AWS | In This Repo |
| :--- | :--- | :--- | :--- |
| Object Storage / Lake | Cloud Storage (GCS) | Amazon S3 | `lakehouse-raw`, `lakehouse-bronze`, `lakehouse-gold` with versioning & lifecycle tiering |
| Storage Lifecycle | Object Lifecycle Management (Nearline/Coldline/Archive) | S3 Lifecycle Rules (`STANDARD_IA` / `GLACIER`) | Transitions raw/bronze objects after 30 / 60 / 90 days |
| Encryption at Rest | Cloud KMS (CMEK) | AWS KMS (CMK) | Customer-managed key with rotation enforced on all buckets |
| Compute Identity | IAM Service Account | IAM Role + Policy | Least-privilege ETL runner role scoped to required bucket prefixes & KMS key |
| Serverless SQL / Catalog | BigQuery (Datasets & External Tables) | Athena + Glue Data Catalog (Redshift for DW) | Glue databases & partitioned Parquet tables + Athena SQL examples |
| Schema-on-Read Format | GCS External Parquet / BigLake | S3 Hive-partitioned Parquet (`dt=YYYY-MM-DD`) | Explicit PyArrow schemas with Athena partition projection |
| Python Data Stack | `google-cloud-storage` + DuckDB / PyArrow | `boto3` + DuckDB / PyArrow | `src/lakehouse/ingest.py` and `src/lakehouse/transform.py` |
| IaC Provider | Terraform (`google` provider) | Terraform (`aws` provider) | `terraform/` with `localstack.tfvars` / `aws.tfvars.example` |
| Local Emulation | fake-gcs-server / BigQuery emulator | LocalStack (Docker) | `docker-compose.yml` running S3, KMS, IAM, STS at $0 |

---

## CI Pipeline

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on every push and pull request:
1. **`ruff check`** & **`ruff format --check`**
2. **`pytest -m "not integration"`** (unit tests)
3. **`terraform fmt -check -recursive`** & **`terraform validate`**
4. **LocalStack E2E integration job** (`docker compose up -d --wait`, `terraform apply`, `pytest -m integration`)
