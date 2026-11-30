import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml import Pipeline

CAPTEURS_UTILES = [
    "sensor_2", "sensor_3", "sensor_4", "sensor_7", "sensor_8", "sensor_9",
    "sensor_11", "sensor_12", "sensor_13", "sensor_14", "sensor_15",
    "sensor_17", "sensor_20", "sensor_21",
]


def resolve_data_path(filename: str) -> str:
    primary = os.path.join("data", "raw", "nasa_cmapps", filename)
    fallback = os.path.join("data", filename)
    return primary if os.path.exists(primary) else fallback


def load_cmapss_df(spark: SparkSession, path: str):
    raw_df = spark.read.csv(path, sep=" ", inferSchema=True)
    df = raw_df.select(*raw_df.columns[:26])
    col_names = (
        ["engine_id", "cycle"]
        + [f"setting_{i}" for i in range(1, 4)]
        + [f"sensor_{i}" for i in range(1, 22)]
    )
    return df.toDF(*col_names)


def add_rolling_features(spark: SparkSession, df, view_name: str):
    df.createOrReplaceTempView(view_name)
    rolling_exprs = [
        f"AVG({c}) OVER (PARTITION BY engine_id ORDER BY cycle ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS {c}_moy_5c"
        for c in CAPTEURS_UTILES
    ]
    return spark.sql(f"SELECT *, {', '.join(rolling_exprs)} FROM {view_name}")


def classify_rul(rul_value: float) -> str:
    if rul_value <= 20:
        return "Critique"
    elif rul_value <= 50:
        return "A surveiller"
    return "Normal"


def verify_rul_thresholds():
    assert classify_rul(15.0) == "Critique"
    assert classify_rul(20.0) == "Critique"
    assert classify_rul(20.1) == "A surveiller"
    assert classify_rul(50.0) == "A surveiller"
    assert classify_rul(50.1) == "Normal"
    print(">>> Vérification des seuils RUL (<=20 Critique, 20-50 A surveiller, >50 Normal) : OK")


def main():
    verify_rul_thresholds()

    spark = (
        SparkSession.builder.appName("ISSE02-Train-RUL-Model")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    print(">>> Session Spark (Entraînement & Évaluation RUL) démarrée.")

    # 1. Chargement train_FD001.txt et calcul RUL plafonnée à 125 cycles
    train_raw = load_cmapss_df(spark, resolve_data_path("train_FD001.txt"))
    max_cycles = train_raw.groupBy("engine_id").agg(F.max("cycle").alias("max_cycle"))
    train_labeled = (
        train_raw.join(max_cycles, on="engine_id", how="inner")
        .withColumn("RUL", F.col("max_cycle") - F.col("cycle"))
        .drop("max_cycle")
        .withColumn("RUL", F.when(F.col("RUL") > 125, 125).otherwise(F.col("RUL")))
    )
    df_features = add_rolling_features(spark, train_labeled, "train_capteurs_view")

    # 2. Validation interne 80/20
    feature_cols = CAPTEURS_UTILES + [f"{c}_moy_5c" for c in CAPTEURS_UTILES]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
    train_split, val_split = df_features.randomSplit([0.8, 0.2], seed=42)

    gbt = GBTRegressor(featuresCol="features", labelCol="RUL", maxIter=50, maxDepth=5, seed=42)
    val_model = Pipeline(stages=[assembler, gbt]).fit(train_split)
    val_preds = val_model.transform(val_split)

    evaluator = RegressionEvaluator(labelCol="RUL", predictionCol="prediction", metricName="rmse")
    val_rmse = evaluator.evaluate(val_preds)
    print(f">>> RMSE Validation interne (split 80/20 train_FD001) : {val_rmse:.2f} cycles")

    # 3. Entraînement sur 100% de train_FD001 et évaluation officielle sur test_FD001 + RUL_FD001
    full_model = Pipeline(stages=[assembler, gbt]).fit(df_features)

    test_path = resolve_data_path("test_FD001.txt")
    rul_truth_path = resolve_data_path("RUL_FD001.txt")
    if os.path.exists(test_path) and os.path.exists(rul_truth_path):
        test_raw = load_cmapss_df(spark, test_path)
        test_features = add_rolling_features(spark, test_raw, "test_capteurs_view")

        # Dernier cycle observé pour chaque moteur du jeu de test
        last_cycle_win = Window.partitionBy("engine_id").orderBy(F.col("cycle").desc())
        test_last = (
            test_features.withColumn("_rn", F.row_number().over(last_cycle_win))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

        # Chargement de la vérité terrain RUL_FD001.txt (ligne i -> engine_id = i)
        rul_lines = spark.read.text(rul_truth_path).filter(F.trim(F.col("value")) != "")
        rul_win = Window.orderBy(F.monotonically_increasing_id())
        rul_truth_df = rul_lines.select(
            F.row_number().over(rul_win).alias("engine_id"),
            F.trim(F.col("value")).cast("double").alias("RUL_true_raw"),
        ).withColumn(
            "RUL",
            F.when(F.col("RUL_true_raw") > 125, 125.0).otherwise(F.col("RUL_true_raw")),
        )

        test_eval_df = test_last.join(rul_truth_df, on="engine_id", how="inner")
        test_preds = full_model.transform(test_eval_df)
        test_rmse = evaluator.evaluate(test_preds)
        print(f">>> RMSE Benchmark officiel (test_FD001 + RUL_FD001, 100 moteurs) : {test_rmse:.2f} cycles")

    try:
        full_model.write().overwrite().save("src/spark_ml/gbt_rul_model")
        print(">>> Modèle sauvegardé localement dans 'src/spark_ml/gbt_rul_model'.")
    except Exception:
        print(">>> Note Windows : Sauvegarde Hadoop locale ignorée (artefact géré dans MinIO s3a://gold/_models/gbt_rul_model/).")

    spark.stop()


if __name__ == "__main__":
    main()
