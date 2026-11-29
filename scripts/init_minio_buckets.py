"""Create the ISSE-02 lakehouse buckets in a local MinIO instance.

Run from the repository root:
    .venv\\Scripts\\python.exe scripts\\init_minio_buckets.py

Credentials are read from process environment variables or the repository's
.env file. The host endpoint defaults to http://localhost:9000.
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = PROJECT_ROOT / ".env"
REQUIRED_BUCKETS = ("bronze", "silver", "gold")


def load_env_file(path: Path) -> None:
    """Load simple KEY=VALUE .env entries without overriding process values."""
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip()
        if value.startswith(("'", '"')) and value.endswith(("'", '"')) and len(value) >= 2:
            value = value[1:-1]
        if key:
            os.environ.setdefault(key, value)


def main() -> int:
    load_env_file(ENV_FILE)

    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")
    # This script runs on the Windows host, so localhost is correct here.
    endpoint = os.getenv("MINIO_HOST_ENDPOINT", "http://localhost:9000").rstrip("/")

    if not access_key or not secret_key:
        print("ERROR: MINIO_ROOT_USER and MINIO_ROOT_PASSWORD must be set in .env.", file=sys.stderr)
        return 1
    if any(marker in secret_key.lower() for marker in ("change-me", "replace-me", "your-password", "placeholder")):
        print("ERROR: Replace the example MinIO password in .env before continuing.", file=sys.stderr)
        return 1

    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=5,
            read_timeout=10,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )

    print(f"Connecting to MinIO at {endpoint} ...")
    last_error: Exception | None = None
    for attempt in range(1, 8):
        try:
            existing = {bucket["Name"] for bucket in s3.list_buckets().get("Buckets", [])}
            break
        except (BotoCoreError, ClientError) as exc:
            last_error = exc
            if attempt == 7:
                print(f"ERROR: MinIO is not reachable or credentials were rejected: {exc}", file=sys.stderr)
                return 1
            print(f"MinIO is not ready yet (attempt {attempt}/7); retrying in 2 seconds...")
            time.sleep(2)
    else:  # defensive; the loop returns on the final failure
        print(f"ERROR: {last_error}", file=sys.stderr)
        return 1

    try:
        for bucket_name in REQUIRED_BUCKETS:
            if bucket_name in existing:
                print(f"[EXISTS]  {bucket_name}")
            else:
                s3.create_bucket(Bucket=bucket_name)
                print(f"[CREATED] {bucket_name}")

        print("\nBucket initialization completed successfully.")
        print("No existing buckets or objects were deleted or overwritten.")
        return 0
    except (BotoCoreError, ClientError) as exc:
        print(f"ERROR: Bucket initialization failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
