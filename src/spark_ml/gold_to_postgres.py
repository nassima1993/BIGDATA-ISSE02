
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("Gold-To-Postgres")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .getOrCreate()
)

# 1. Lire les prédictions depuis MinIO Gold
gold = spark.read.format("hudi").load(
    "s3a://gold/etat_sante_moteurs_hudi/"
)

# 2. Préparer les colonnes pour PostgreSQL
predictions = gold.select(
    col("id_moteur").cast("integer"),
    col("cycle").cast("integer"),
    col("RUL_predite").cast("double").alias("rul_predite"),
    col("etat_sante").cast("string"),
    col("timestamp_calcul").cast("timestamp")
)

print("Nombre de prédictions à transférer :", predictions.count())

# 3. Écrire dans la table temporaire PostgreSQL
jdbc_url = "jdbc:postgresql://postgres:5432/maintenance_db"

(
    predictions.write
    .format("jdbc")
    .option("url", jdbc_url)
    .option("dbtable", "engine_predictions_staging")
    .option("user", os.environ["POSTGRES_USER"])
    .option("password", os.environ["POSTGRES_PASSWORD"])
    .option("driver", "org.postgresql.Driver")
    .mode("overwrite")
    .save()
)

print("Transfert vers PostgreSQL staging terminé.")

spark.stop()
