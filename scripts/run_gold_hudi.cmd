@echo off
setlocal
docker run --rm --network bigdata-isse02_default ^
  -v "%CD%:/opt/project" ^
  -v isse02_ivy_cache:/tmp/ivy ^
  -w /opt/project ^
  -e MINIO_ROOT_USER=%MINIO_ROOT_USER% ^
  -e MINIO_ROOT_PASSWORD=%MINIO_ROOT_PASSWORD% ^
  -e MINIO_ENDPOINT=http://minio:9000 ^
  -e PYTHONPATH=/tmp/ivy/pylibs ^
  apache/spark:3.5.3 ^
  bash -c "python3 -c 'import numpy' 2>/dev/null || pip install --no-cache-dir --target=/tmp/ivy/pylibs numpy && /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy --packages org.apache.hadoop:hadoop-aws:3.3.4,org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 src/spark_ml/predict_rul_batch.py"
