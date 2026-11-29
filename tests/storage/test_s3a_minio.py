"""Spark S3A smoke test: write, read and clean a temporary JSON prefix in Bronze."""
from __future__ import annotations

import os
import uuid

from pyspark.sql import SparkSession


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("ISSE02-S3A-MinIO-Smoke-Test")
        .master("local[2]")
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def main() -> int:
    spark = None
    test_path = f"s3a://bronze/_storage_tests/s3a/{uuid.uuid4().hex}/"
    try:
        spark = build_spark()
        spark.sparkContext.setLogLevel("WARN")

        expected = [(1, "S3A write/read check", 518.67)]
        source = spark.createDataFrame(expected, ["test_id", "message", "sensor_value"]).coalesce(1)
        source.write.mode("errorifexists").json(test_path)

        actual = spark.read.json(test_path).collect()
        if len(actual) != 1:
            raise AssertionError(f"Expected 1 row, received {len(actual)}")
        row = actual[0]
        if row["test_id"] != 1 or row["message"] != "S3A write/read check" or abs(row["sensor_value"] - 518.67) > 0.001:
            raise AssertionError(f"Read-back data did not match the source: {row}")

        print("SUCCESS: Spark wrote JSON to and read it back from MinIO Bronze.")
        print(f"Temporary test prefix: {test_path}")
        return 0
    except Exception as exc:
        print(f"FAILED: S3A MinIO smoke test: {exc}")
        raise
    finally:
        if spark is not None:
            try:
                uri = spark._jvm.java.net.URI("s3a://bronze/")
                fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
                    uri, spark._jsc.hadoopConfiguration()
                )

                target = spark._jvm.org.apache.hadoop.fs.Path(test_path)

                if fs.exists(target):
                    deleted = fs.delete(target, True)

                    if not deleted and fs.exists(target):
                        raise RuntimeError(f"Cleanup failed: {test_path}")

                if fs.exists(target):
                    raise RuntimeError(f"Cleanup verification failed: {test_path}")

                print("Temporary S3A test data cleaned up.")

            except Exception as cleanup_error:
                print(f"WARNING: Could not clean temporary S3A test data: {cleanup_error}")

            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
