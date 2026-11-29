# ISSE-02 — Bronze / MinIO Handoff

## Completed and verified on Student 2's machine

- MinIO is configured as a Docker Compose service named `minio`.
- The MinIO container is `isse02-minio` and listens on API port `9000` and console port `9001`.
- MinIO data persists in the Docker volume `minio_data`.
- Buckets `bronze`, `silver`, and `gold` exist in Student 2's local MinIO instance.
- The official `apache/spark:3.5.3` image was inspected and reported Java 11.0.24, Spark 3.5.3, Scala 2.12.18, and Hadoop client API 3.3.4.
- Spark successfully wrote one JSON row to `s3a://bronze/_connectivity_test/`, read it back, and printed `SUCCESS: Spark wrote to and read from MinIO.` The temporary test script and test prefix were removed after the test.

## Storage addresses

| Use | Address |
|---|---|
| MinIO console from host | `http://localhost:9001` |
| MinIO S3 API from host scripts | `http://localhost:9000` |
| MinIO S3 API from sibling containers | `http://minio:9000` |
| Bronze production destination | `s3a://bronze/capteurs_moteurs/` |

## Bronze payload contract discussed by the team

Preserve the producer fields `engine_id`, `cycle`, `setting_1` through `setting_3`, and `sensor_1` through `sensor_21`. Student 3's Spark ingestion job appends `ingestion_timestamp`. Bronze is raw ingestion; do not run Silver cleaning or rolling-feature calculations in this layer.

## Repeatable setup and tests

- `scripts\setup_storage.cmd`: create/use `.venv`, install Boto3, start MinIO, create missing buckets, and verify bucket write/read/delete.
- `scripts\run_s3a_smoke_test.cmd`: verify Spark 3.5.3 can write/read JSON through Hadoop S3A.
- `scripts\run_hudi_smoke_test.cmd`: verify Hudi 0.15.0 write/read against MinIO for isolated Silver/Gold test tables.
- Full instructions: `docs/STORAGE_SETUP.md`.

## Still pending

The real Kafka → Spark Structured Streaming → MinIO Bronze pipeline is not yet verified end-to-end. Student 3 implements the streaming consumer and write job. Student 2 verifies that the data appears under `s3a://bronze/capteurs_moteurs/`, can be read back, and that the agreed persistent checkpoint path is separate from the raw data prefix.
