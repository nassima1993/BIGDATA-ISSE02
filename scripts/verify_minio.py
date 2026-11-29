"""Run a non-destructive write/read/delete check against all project buckets."""
from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
BUCKETS = ("bronze", "silver", "gold")


def load_env_file(path: Path) -> None:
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
    load_env_file(PROJECT_ROOT / ".env")
    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")
    endpoint = os.getenv("MINIO_HOST_ENDPOINT", "http://localhost:9000").rstrip("/")
    if not access_key or not secret_key:
        print("ERROR: MinIO credentials are missing from .env.", file=sys.stderr)
        return 1

    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )

    run_id = uuid.uuid4().hex
    payload = f"ISSE-02 MinIO health check: {run_id}".encode("utf-8")
    failures = 0
    for bucket in BUCKETS:
        key = f"_healthchecks/{run_id}.txt"
        try:
            s3.put_object(Bucket=bucket, Key=key, Body=payload, ContentType="text/plain")
            response = s3.get_object(Bucket=bucket, Key=key)
            actual = response["Body"].read()
            if actual != payload:
                raise RuntimeError("Read-back content did not match the written test content.")
            print(f"[PASS] {bucket}: write and read succeeded")
        except (BotoCoreError, ClientError, RuntimeError) as exc:
            failures += 1
            print(f"[FAIL] {bucket}: {exc}", file=sys.stderr)
        finally:
            try:
                s3.delete_object(Bucket=bucket, Key=key)
            except (BotoCoreError, ClientError) as exc:
                failures += 1
                print(f"[WARN] Could not remove temporary object from {bucket}: {exc}", file=sys.stderr)

    if failures:
        print(f"MinIO verification finished with {failures} issue(s).", file=sys.stderr)
        return 1
    print("\nSUCCESS: all three buckets passed write/read/delete checks.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
