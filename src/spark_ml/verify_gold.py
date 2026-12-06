import os
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Verify-Gold")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)

gold = spark.read.format("hudi").load(
    "s3a://gold/etat_sante_moteurs_hudi/"
)

print("=== SCHEMA GOLD ===")
gold.printSchema()

print("=== NOMBRE DE LIGNES ===")
print(gold.count())

print("=== PREMIERES PREDICTIONS ===")
gold.select(
    "id_moteur",
    "cycle",
    "RUL_predite",
    "etat_sante",
    "timestamp_calcul"
).show(10, truncate=False)

spark.stop()
