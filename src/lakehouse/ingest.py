"""Ingest partitioned raw JSONL/CSV files into the S3 raw landing bucket."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from lakehouse.aws_client import get_s3_client, put_object_encrypted
from lakehouse.config import LakehouseConfig

CONTENT_TYPES = {
    ".jsonl": "application/x-ndjson",
    ".csv": "text/csv",
}


def discover_raw_files(input_dir: Path) -> list[Path]:
    """Return sorted list of raw event JSONL and order CSV files."""
    if not input_dir.exists():
        raise FileNotFoundError(f"Raw input directory does not exist: {input_dir}")

    files = [
        p for p in sorted(input_dir.rglob("*")) if p.is_file() and p.suffix.lower() in CONTENT_TYPES
    ]
    if not files:
        raise FileNotFoundError(f"No .jsonl or .csv files found under: {input_dir}")
    return files


def ingest_raw_files(
    *,
    input_dir: Path,
    config: LakehouseConfig,
    s3_client: Any | None = None,
) -> list[str]:
    """Upload raw partitioned files to s3://<raw_bucket>/<relative_key> with SSE-KMS."""
    client = s3_client or get_s3_client(config)
    files = discover_raw_files(input_dir)
    uploaded_keys: list[str] = []

    for path in files:
        key = path.relative_to(input_dir).as_posix()
        suffix = path.suffix.lower()
        put_object_encrypted(
            client,
            bucket=config.raw_bucket,
            key=key,
            body=path.read_bytes(),
            content_type=CONTENT_TYPES[suffix],
            kms_key_id=config.kms_key_id,
            metadata={
                "pipeline": "lakehouse-ingest",
                "source_format": suffix.lstrip("."),
            },
        )
        uploaded_keys.append(key)

    return uploaded_keys


def main() -> None:
    parser = argparse.ArgumentParser(description="Upload raw partitioned files to S3.")
    parser.add_argument("--input-dir", type=Path, default=Path("data/raw"))
    args = parser.parse_args()

    config = LakehouseConfig.from_env()
    keys = ingest_raw_files(input_dir=args.input_dir, config=config)
    print(json.dumps({"bucket": config.raw_bucket, "uploaded_keys": keys}, indent=2))


if __name__ == "__main__":
    main()
