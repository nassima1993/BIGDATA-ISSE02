"""Hudi-on-MinIO smoke tests for the proposed Silver and Gold key designs.

Writes only under _storage_tests/ prefixes and removes those prefixes after
read-back checks. It does not create or overwrite the production Hudi paths.
"""
from __future__ import annotations

import os
import uuid
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

RUN_ID = uuid.uuid4().hex
SILVER_PATH = f"s3a://silver/_storage_tests/hudi/silver/{RUN_ID}/"
GOLD_PATH = f"s3a://gold/_storage_tests/hudi/gold/{RUN_ID}/"


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("ISSE02-Hudi-MinIO-Smoke-Test")
        .master("local[2]")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def hudi_write(df, table_name: str, base_path: str, record_key: str, precombine: str, keygen: str, partition_field: str | None = None) -> None:
    options = {
        "hoodie.table.name": table_name,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.metadata.enable": "false",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": record_key,
        "hoodie.datasource.write.precombine.field": precombine,
        "hoodie.datasource.write.keygenerator.class": keygen,
    }
    if partition_field:
        options["hoodie.datasource.write.partitionpath.field"] = partition_field
    df.coalesce(1).write.format("hudi").options(**options).mode("overwrite").save(base_path)


def test_silver(spark: SparkSession) -> None:
    schema = StructType([
        StructField("id_moteur", IntegerType(), False),
        StructField("cycle", IntegerType(), False),
        StructField("ingestion_timestamp", TimestampType(), False),
        StructField("sensor_1", DoubleType(), False),
        StructField("test_partition", StringType(), False),
    ])
    rows = [
        (1, 10, datetime(2026, 11, 29, 10, 0, 0), 518.0, "smoke"),
        (1, 10, datetime(2026, 11, 29, 10, 1, 0), 518.5, "smoke"),  # duplicate key; later timestamp wins
        (1, 11, datetime(2026, 11, 29, 10, 2, 0), 519.0, "smoke"),
        (2, 10, datetime(2026, 11, 29, 10, 3, 0), 517.2, "smoke"),
    ]
    frame = spark.createDataFrame(rows, schema)
    hudi_write(
        frame,
        table_name=f"silver_storage_smoke_{RUN_ID[:8]}",
        base_path=SILVER_PATH,
        record_key="id_moteur,cycle",
        precombine="ingestion_timestamp",
        keygen="org.apache.hudi.keygen.ComplexKeyGenerator",
        partition_field="test_partition",
    )

    result = spark.read.format("hudi").load(SILVER_PATH)
    actual_count = result.count()
    latest = result.filter("id_moteur = 1 AND cycle = 10").select("sensor_1").collect()
    if actual_count != 3:
        raise AssertionError(f"Silver: expected 3 records after deduplicating the composite key; got {actual_count}")
    if len(latest) != 1 or abs(latest[0]["sensor_1"] - 518.5) > 0.001:
        raise AssertionError("Silver: the latest record for engine 1 / cycle 10 was not selected.")
    print("PASS: Silver Hudi table write/read, composite key and ingestion_timestamp precombine.")


def test_gold(spark: SparkSession) -> None:
    schema = StructType([
        StructField("id_moteur", IntegerType(), False),
        StructField("timestamp_calcul", TimestampType(), False),
        StructField("RUL_predite", DoubleType(), False),
        StructField("etat_sante", StringType(), False),
    ])
    rows = [
        (1, datetime(2026, 11, 29, 11, 0, 0), 40.0, "A surveiller"),
        (1, datetime(2026, 11, 29, 11, 1, 0), 15.0, "Critique"),  # latest status for engine 1
        (2, datetime(2026, 11, 29, 11, 2, 0), 80.0, "Normal"),
    ]
    frame = spark.createDataFrame(rows, schema)
    hudi_write(
        frame,
        table_name=f"gold_storage_smoke_{RUN_ID[:8]}",
        base_path=GOLD_PATH,
        record_key="id_moteur",
        precombine="timestamp_calcul",
        keygen="org.apache.hudi.keygen.NonpartitionedKeyGenerator",
    )

    result = spark.read.format("hudi").load(GOLD_PATH)
    actual_count = result.count()
    latest = result.filter("id_moteur = 1").select("RUL_predite", "etat_sante").collect()
    if actual_count != 2:
        raise AssertionError(f"Gold: expected 2 current engine records; got {actual_count}")
    if len(latest) != 1 or abs(latest[0]["RUL_predite"] - 15.0) > 0.001 or latest[0]["etat_sante"] != "Critique":
        raise AssertionError("Gold: the latest prediction for engine 1 was not selected.")
    print("PASS: Gold Hudi table write/read, engine key and timestamp_calcul precombine.")



def clean_prefix(spark: SparkSession, bucket_uri: str, path: str) -> None:
    uri = spark._jvm.java.net.URI(bucket_uri)

    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        uri,
        spark._jsc.hadoopConfiguration()
    )

    target = spark._jvm.org.apache.hadoop.fs.Path(path)

    if fs.exists(target):
        deleted = fs.delete(target, True)

        if not deleted and fs.exists(target):
            raise RuntimeError(
                f"Cleanup failed: could not delete {path}"
            )

    if fs.exists(target):
        raise RuntimeError(
            f"Cleanup verification failed: {path} still exists"
        )

    print(f"[PASS] Cleanup verified: {path}")


def main() -> int:
    spark = None
    try:
        spark = build_spark()
        spark.sparkContext.setLogLevel("WARN")
        test_silver(spark)
        test_gold(spark)
        print("\nSUCCESS: Silver and Gold Hudi tables were written to MinIO and read back successfully.")
        print("Only isolated _storage_tests/ prefixes were used; production paths were not touched.")
        return 0
    finally:
        if spark is not None:
            for bucket_uri, path in (("s3a://silver/", SILVER_PATH), ("s3a://gold/", GOLD_PATH)):
                try:
                    clean_prefix(spark, bucket_uri, path)
                except Exception as cleanup_error:
                    print(f"WARNING: Could not clean test prefix {path}: {cleanup_error}")
            spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
