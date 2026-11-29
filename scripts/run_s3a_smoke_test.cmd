@echo off
setlocal
cd /d "%~dp0.."

if not exist .env (
    echo ERROR: .env is required. Create it from .env.example and set MinIO credentials.
    exit /b 1
)

for /f "delims=" %%I in ('docker compose ps -q minio') do set "MINIO_CONTAINER=%%I"
if not defined MINIO_CONTAINER (
    echo ERROR: MinIO is not running. Run scripts\setup_storage.cmd first.
    exit /b 1
)
for /f "delims=" %%N in ('docker inspect -f "{{range $name, $v := .NetworkSettings.Networks}}{{$name}}{{end}}" %MINIO_CONTAINER%') do set "MINIO_NETWORK=%%N"
if not defined MINIO_NETWORK (
    echo ERROR: Could not determine the Docker network used by MinIO.
    exit /b 1
)

echo Running Spark S3A smoke test on Docker network %MINIO_NETWORK% ...
docker run --rm --network "%MINIO_NETWORK%" --env-file .env -e MINIO_ENDPOINT=http://minio:9000 -v "%CD%\tests\storage\test_s3a_minio.py:/opt/spark-app/test_s3a_minio.py:ro" --entrypoint /bin/bash apache/spark:3.5.3 -lc "mkdir -p /tmp/ivy && /opt/spark/bin/spark-submit --master local[2] --conf spark.jars.ivy=/tmp/ivy --repositories https://repo.maven.apache.org/maven2 --packages org.apache.hadoop:hadoop-aws:3.3.4 /opt/spark-app/test_s3a_minio.py"
exit /b %errorlevel%
