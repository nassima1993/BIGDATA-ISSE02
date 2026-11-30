# ISSE-02 Storage Setup — Student 2 Handoff

This folder contains repeatable setup and storage smoke tests for the MinIO lakehouse used by the ISSE-02 predictive-maintenance project.

## Scope and status

The storage infrastructure and Spark-to-MinIO S3A connectivity have already been tested on Student 2's machine. The scripts in this contribution make the MinIO setup repeatable and provide further smoke tests for S3A and Hudi. They do **not** replace Student 3's Kafka Structured Streaming consumer or prove the end-to-end Kafka → Bronze pipeline.

## Versions agreed for the shared Spark environment

| Component | Version |
|---|---|
| Java | 11.0.24 (verified in `apache/spark:3.5.3`) |
| Spark | 3.5.3 |
| Scala | 2.12.18 |
| Hadoop | 3.3.4 |
| Hudi | 0.15.0 |

Hudi 0.15.x supports Spark 3.5.x. Official Hudi 0.15.0 Spark quick-start: https://hudi.apache.org/docs/0.15.0/quick-start-guide/

## Storage destinations

| Layer | Bucket | Production base path | Proposed record key | Proposed precombine field |
|---|---|---|---|---|
| Bronze | `bronze` | `s3a://bronze/capteurs_moteurs/` | Raw event; no Hudi key | Not applicable |
| Silver | `silver` | `s3a://silver/capteurs_moteurs_hudi/` | `id_moteur,cycle` (composite) | `ingestion_timestamp` |
| Gold | `gold` | `s3a://gold/etat_sante_moteurs_hudi/` | `id_moteur` (latest current state) | `timestamp_calcul` |

Silver and Gold keys are the current team design proposal and should be confirmed at the Student 2 / Student 3 integration boundary before the production tables are written. The smoke test exercises these proposed semantics in isolated test paths.

## Prerequisites

- Docker Desktop is running.
- Repository root has `docker-compose.yml` with a Compose service named `minio` and persistent volume `minio_data`.
- Repository root has a local `.env` containing `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD`.
- `.env` must never be committed. Keep `.env` in `.gitignore`; commit only `.env.example` with placeholders.
- Python is installed on the Windows host.
- The Spark image `apache/spark:3.5.3` is used for Spark tests.

For host-side Python scripts, MinIO is reached at `http://localhost:9000`. For Spark running in the same Docker Compose network, the endpoint is `http://minio:9000`.

## One-command MinIO setup (Windows CMD)

From the repository root, run:

```cmd
scripts\setup_storage.cmd
```

The script:

1. Creates `.venv` if it does not exist.
2. Installs the host-side Boto3 dependency from `requirements-minio.txt` into `.venv`.
3. Starts the Compose `minio` service.
4. Creates the `bronze`, `silver`, and `gold` buckets if missing.
5. Runs a write/read/delete health check in each bucket under a temporary `_healthchecks/` object key.

It does not delete or overwrite existing buckets or production objects. If `.env` is missing, the script copies `.env.example` to `.env` and stops so the teammate can set private credentials.

## Spark S3A test

Run:

```cmd
scripts\run_s3a_smoke_test.cmd
```

This starts a temporary Spark 3.5.3 container on the same Docker network as MinIO and resolves `org.apache.hadoop:hadoop-aws:3.3.4` through Maven. It writes one JSON record to a unique prefix under `s3a://bronze/_storage_tests/s3a/`, reads it back, checks the contents, and attempts to remove the temporary prefix.

The test uses a temporary Ivy cache at `/tmp/ivy`, because the default Ivy cache path in the Spark image failed in the earlier test. It passes `MINIO_ENDPOINT=http://minio:9000` inside the Spark container. Do not use `localhost:9000` from inside that container.

## Hudi tests for Silver and Gold

Run:

```cmd
scripts\run_hudi_smoke_test.cmd
```

The script resolves both:

- `org.apache.hadoop:hadoop-aws:3.3.4`
- `org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0`

The test creates two temporary Copy-on-Write Hudi tables, reads them back, checks the proposed key/precombine behavior, and attempts to delete the test prefixes afterwards:

- Silver test: composite key `id_moteur,cycle`, using `ComplexKeyGenerator`, ordered by `ingestion_timestamp`.
- Gold test: key `id_moteur`, using `NonpartitionedKeyGenerator`, ordered by `timestamp_calcul`.

The Silver test uses a test-only `test_partition` column so the composite key generator is exercised. This is **not** a production partitioning decision. Both tests use only `_storage_tests/` prefixes. They do not create, overwrite, or validate the real production Hudi table paths.

## Responsibilities and integration boundary

- Student 1: dataset producer and Kafka messages.
- Student 2: MinIO setup, bucket provisioning, storage destinations, storage checks, and coordination of Hudi table storage configuration.
- Student 3: Spark Structured Streaming Kafka consumer, Bronze write job, Silver transformations, and ML/prediction processing.
- Student 4: orchestration/dashboard integration, according to the team's division.

Student 3's stream should preserve the producer payload fields in Bronze and append `ingestion_timestamp`, as already discussed by the team. Before the real stream starts, Student 2 and Student 3 must agree the persistent `checkpointLocation` separately from the Bronze data prefix. A proposed path is `s3a://bronze/_checkpoints/capteurs_moteurs/`, but it is not a production decision until both agree.

## Important safety notes

- Never commit `.env`, passwords, access keys, or `.venv/`.
- The scripts use local test-only prefixes and attempt cleanup. If a test is interrupted, inspect and remove only the corresponding `_storage_tests/` or `_healthchecks/` test objects; do not delete production prefixes.
- The Hudi smoke tests are a compatibility/configuration test, not production table creation. Student 3 should use the agreed schema and keys when implementing the real Silver/Gold writers.
- The actual Kafka → Spark Structured Streaming → MinIO Bronze ingestion remains pending until it is run with real Kafka messages.
- The Hudi 0.15.0 write/read smoke tests for Silver and Gold completed successfully on Student 2's machine. Production Hudi tables and the end-to-end pipeline remain pending.

## Validation Scope and Limitations

The storage smoke tests use synthetic test records, not real NASA C-MAPSS data or Kafka messages.

They validate:
- MinIO bucket provisioning and object operations.
- Spark S3A connectivity and JSON write/read.
- Hudi Silver and Gold table creation, write/read, record-key and precombine behavior.
- Cleanup of isolated test data.

These tests validate the storage infrastructure independently. They do not prove that the complete Kafka → Spark Structured Streaming → Bronze → Silver → ML → Gold pipeline works with real project data.

End-to-end integration, real dataset processing, checkpoint recovery, and production prediction validation remain separate team integration tasks.
