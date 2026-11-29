
# Project Interfaces — ISSE-02

Status: Initial team agreement

## 1. Kafka Interface

- Topic: `capteurs_moteurs`
- Host bootstrap address: `localhost:9092`
- Docker bootstrap address: `kafka:29092`
- Producer: Student 1
- Consumer: Spark Structured Streaming, implemented by Student 3.

### Current JSON schema

| Field | Type |
|---|---|
| engine_id | Integer |
| cycle | Integer |
| setting_1 ... setting_3 | Float |
| sensor_1 ... sensor_21 | Float |

Note:
The producer currently does not send a timestamp.
The ingestion timestamp will be added by Spark.

Kafka message key: To be confirmed against the project-specific data contract.

## 2. Bronze Layer

- Responsible student: Student 2 (storage), Student 3 (Spark integration).
- MinIO bucket: `bronze`
- Storage path: `s3a://bronze/capteurs_moteurs/`
- Format: Raw JSON.
- Consumer technology: Spark Structured Streaming.

Requirements:
- Preserve the original JSON field names and values.
- Add `ingestion_timestamp` as ingestion metadata.
- Do not apply cleaning or feature transformations in Bronze.

## 3. Silver Layer

- Responsible student: Student 2 (Hudi storage), Student 3 (Spark processing).
- MinIO bucket: `silver`
- Hudi table path:
  `s3a://silver/capteurs_moteurs_hudi/`

Operations:
- Standardize field names.
- Clean and deduplicate records.
- Calculate five-cycle rolling averages using Spark SQL.

Proposed Hudi configuration:
- Record key: `id_moteur,cycle`
- Precombine field: `ingestion_timestamp` (to be confirmed).

## 4. Gold Layer

- Responsible student: Student 2 (Hudi storage), Student 3 (ML output).

MinIO bucket: `gold`

Hudi table path:
`s3a://gold/etat_sante_moteurs_hudi/`

Proposed columns:
- id_moteur
- cycle
- RUL_predite
- etat_sante
- timestamp_calcul

Proposed Hudi configuration:
- Record key: `id_moteur`
- Precombine field: `timestamp_calcul`

Health classification:
- Critique: RUL <= 20 cycles
- A surveiller: 20 < RUL <= 50 cycles
- Normal: RUL > 50 cycles

The Gold table represents the latest health status per engine.
Historical health tracking is a separate decision.

## 5. MinIO Connection

- Docker service name: `minio`
- S3 endpoint inside Docker: `http://minio:9000`
- S3 API port: `9000`
- Web Console port: `9001`
- Credentials: supplied through environment variables.
- Spark S3A access requires compatible Hadoop AWS dependencies.

## 6. Responsibility Division

| Student | Responsibility |
|---|---|
| Student 1 | NASA dataset and Kafka Producer |
| Student 2 | MinIO, Bronze/Silver/Gold storage and Hudi organization |
| Student 3 | Spark Structured Streaming, transformations and ML |
| Student 4 | Airflow orchestration and Grafana dashboard |

## 7. Decisions Still To Confirm

- Confirm the agreed Spark 3.5.3 / Hadoop AWS 3.3.4 / Hudi 0.15.0 dependencies in the shared environment.