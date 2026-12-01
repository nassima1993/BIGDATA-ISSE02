# Handoff Etudiant 3 -> Etudiant 4 : Spark Hudi & Prediction RUL

## 1. Emplacement des Donnees & Modele (MinIO)
- **Endpoint Docker** : `http://minio:9000` (reseau `bigdata-isse02_default`) | **Local** : `http://localhost:9000`
- **Credentials** : `minioadmin` / `minioadmin123`
- **Silver (Entree ML)** : `s3a://silver/capteurs_nettoyes_hudi/` (Apache Hudi CoW, cle `id_moteur,cycle`)
- **Modele ML** : `s3a://gold/_models/gbt_rul_model/` (Spark PipelineModel GBTRegressor, RMSE benchmark : `17.68` cycles)
- **Gold (Sortie Grafana)** : `s3a://gold/etat_sante_moteurs_hudi/` (Apache Hudi CoW, cle `id_moteur`)

## 2. Schema Table Gold (etat_sante_moteurs_hudi)
- `id_moteur` (INT) : Identifiant moteur (Cle primaire)
- `cycle` (INT) : Dernier cycle observe
- `RUL_predite` (DOUBLE) : RUL estimee en cycles
- `etat_sante` (STRING) : `Critique` (<= 20) | `A surveiller` (20 < RUL <= 50) | `Normal` (> 50)
- `timestamp_calcul` (STRING) : Timestamp UTC du calcul

## 3. Execution dans Airflow
Executer sequentiellement sur `bigdata-isse02_default` avec `MINIO_ENDPOINT=http://minio:9000` :
1. `src/spark_ml/bronze_to_silver_hudi.py` (Bronze -> Silver Hudi)
2. `src/spark_ml/predict_rul_batch.py` (Silver -> Gold Hudi via le modele dans MinIO)

## 4. Consommation dans Grafana
- **Option A (Recommandee)** : Ajouter une tache finale dans le DAG Airflow qui copie les 8 lignes Gold vers PostgreSQL pour requeter en SQL dans Grafana.
- **Option B** : Lire directement les fichiers Parquet actifs de `s3a://gold/etat_sante_moteurs_hudi/` via DuckDB/Trino.
