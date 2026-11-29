@echo off
setlocal
docker run --rm --network bigdata-isse02_default ^
  -v "%CD%:/opt/project" ^
  -v isse02_ivy_cache:/tmp/ivy ^
  -w /opt/project ^
  -e MINIO_ROOT_USER=minioadmin ^
  -e MINIO_ROOT_PASSWORD=minioadmin123 ^
  -e MINIO_ENDPOINT=http://minio:9000 ^
  -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 ^
  apache/spark:3.5.3 ^
  /opt/spark/bin/spark-submit ^
  --conf spark.jars.ivy=/tmp/ivy ^
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4 ^
  src/spark_ml/streaming_kafka_bronze.py
