.PHONY: help install up down tf-init tf-apply tf-check generate ingest transform run test test-unit test-integration lint clean

PYTHON ?= python
SEED ?= 42
RAW_DIR ?= data/raw
END_DATE ?= 2026-03-10
DAYS ?= 5

help: ## Show available make targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-18s %s\n", $$1, $$2}'

install: ## Install package with dev dependencies
	$(PYTHON) -m pip install -e ".[dev]"

up: ## Start LocalStack and wait until healthy
	docker compose up -d --wait

down: ## Stop LocalStack and remove volumes
	docker compose down -v

tf-init: ## Initialize Terraform for LocalStack
	cd terraform && terraform init

tf-apply: ## Provision S3, KMS, IAM, and Glue resources in LocalStack
	cd terraform && terraform apply -auto-approve -var-file=localstack.tfvars

tf-check: ## Format-check and validate Terraform configuration
	terraform fmt -check -recursive terraform
	cd terraform && terraform init -backend=false -input=false && terraform validate

generate: ## Generate deterministic synthetic e-commerce data
	$(PYTHON) -m lakehouse.generate --seed $(SEED) --end-date $(END_DATE) --days $(DAYS) --output-dir $(RAW_DIR)

ingest: ## Upload raw JSONL/CSV partitions to s3://lakehouse-raw/
	$(PYTHON) -m lakehouse.ingest --input-dir $(RAW_DIR)

transform: ## Run Bronze & Gold DuckDB/PyArrow ETL transformations
	$(PYTHON) -m lakehouse.transform

run: tf-init tf-apply generate ingest transform ## Provision infra, generate, ingest, and transform

test: ## Run full unit + LocalStack integration test suite
	$(PYTHON) -m pytest

test-unit: ## Run unit tests only (no Docker required)
	$(PYTHON) -m pytest -m "not integration"

test-integration: ## Run LocalStack integration tests only
	$(PYTHON) -m pytest -m integration

lint: ## Run ruff lint and format checks
	ruff check src tests
	ruff format --check src tests

clean: ## Remove generated data and temporary caches
	rm -rf $(RAW_DIR) .pytest_cache .ruff_cache
