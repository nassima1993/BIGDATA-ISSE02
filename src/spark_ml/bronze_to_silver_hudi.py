import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

CAPTEURS_UTILES = [
    "sensor_2", "sensor_3", "sensor_4", "sensor_7", "sensor_8", "sensor_9",
    "sensor_11", "sensor_12", "sensor_13", "sensor_14", "sensor_15",
    "sensor_17", "sensor_20", "sensor_21",
]


def get_hudi_spark_session(app_name: str) -> SparkSession:
    minio_user = os.getenv("MINIO_ROOT_USER", "minioadmin")
    minio_pass = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_pass)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def main():
    spark = get_hudi_spark_session("ISSE02-Bronze-To-Silver-Hudi")
    spark.sparkContext.setLogLevel("WARN")
    print(">>> Session Spark Hudi (Bronze -> Silver) démarrée.")

    bronze_path = "s3a://bronze/capteurs_moteurs/"
    silver_hudi_path = "s3a://silver/capteurs_moteurs_hudi/"

    # 1. Lecture JSON brut depuis MinIO Bronze
    raw_df = spark.read.json(bronze_path)
    if raw_df.rdd.isEmpty():
        print(">>> Aucune donnée trouvée dans Bronze (s3a://bronze/capteurs_moteurs/).")
        spark.stop()
        return

    # 2. Standardisation du schéma (engine_id -> id_moteur) et nettoyage
    clean_df = (
        raw_df.withColumnRenamed("engine_id", "id_moteur")
        .filter(F.col("id_moteur").isNotNull() & F.col("cycle").isNotNull())
        .withColumn("id_moteur", F.col("id_moteur").cast("int"))
        .withColumn("cycle", F.col("cycle").cast("int"))
    )

    # 3. Déduplication sur (id_moteur, cycle) en gardant l'ingestion la plus récente
    dedup_window = Window.partitionBy("id_moteur", "cycle").orderBy(F.col("ingestion_timestamp").desc())
    dedup_df = (
        clean_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # 4. Feature Engineering Spark SQL : moyennes glissantes sur 5 cycles
    dedup_df.createOrReplaceTempView("capteurs_silver_tmp")
    rolling_exprs = [
        f"AVG({c}) OVER (PARTITION BY id_moteur ORDER BY cycle ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS {c}_moy_5c"
        for c in CAPTEURS_UTILES
    ]
    silver_df = spark.sql(f"SELECT *, {', '.join(rolling_exprs)} FROM capteurs_silver_tmp")

    # 5. Écriture Upsert dans Apache Hudi Silver (clé composite id_moteur,cycle)
    hudi_silver_options = {
        "hoodie.table.name": "capteurs_moteurs_hudi",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "id_moteur,cycle",
        "hoodie.datasource.write.precombine.field": "ingestion_timestamp",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.ComplexKeyGenerator",
        "hoodie.datasource.write.partitionpath.field": "",
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.insert.shuffle.parallelism": "2",
    }

    (
        silver_df.write.format("hudi")
        .options(**hudi_silver_options)
        .mode("append")
        .save(silver_hudi_path)
    )

    total_rows = spark.read.format("hudi").load(silver_hudi_path).count()
    print(f">>> Silver Hudi mis à jour avec succès : {total_rows} enregistrements totaux dans {silver_hudi_path}")
    spark.stop()


if __name__ == "__main__":
    main()
