# Maintenance Prédictive Temps Réel de Moteurs d'Avion (`BIGDATA-ISSE02`)

Projet Big Data de bout en bout implémentant une **architecture Médaillon (Bronze, Silver, Gold)** pour la surveillance temps réel et la prédiction de la durée de vie résiduelle (**RUL — *Remaining Useful Life***) de moteurs d'avion.

---

## 1. Architecture Globale du Pipeline

Le système repose sur une infrastructure conteneurisée (**Docker**) combinant ingestion temps réel, stockage objet S3-compatible (**MinIO**), tables transactionnelles Lakehouse (**Apache Hudi**) et apprentissage automatique (**Spark MLlib**) :

```text
[Simulateur / Capteurs]
         │
         ▼
  (Apache Kafka)  ── Topic: capteurs_moteurs
         │
         ▼  [1. Spark Structured Streaming]
┌─────────────────────────────────────────────────────────┐
│  COUCHE BRONZE (MinIO : s3a://bronze/capteurs_moteurs/)  │  Données brutes archivées
└─────────────────────────────────────────────────────────┘
         │
         ▼  [2. Spark Batch + Apache Hudi (UPSERT)]
┌─────────────────────────────────────────────────────────┐
│  COUCHE SILVER (MinIO : s3a://silver/capteurs_moteurs_hudi/) │  Données nettoyées + Features glissantes
└─────────────────────────────────────────────────────────┘
         │
         ▼  [3. Spark MLlib (GBTRegressor)]
┌─────────────────────────────────────────────────────────┐
│  COUCHE GOLD (MinIO : s3a://gold/etat_sante_moteurs_hudi/)   │  RUL prédite + État de santé par moteur
└─────────────────────────────────────────────────────────┘
         │
         ▼  [4. Visualisation & Alerting]
  [Dashboard Temps Réel (Streamlit / Grafana / BI)]
```

---

## 2. Structure du Projet

```text
BIGDATA-ISSE02/
├── docker-compose.yml              # Orchestration des services (Kafka, Zookeeper, MinIO, Spark)
├── docs/                           # Documentation technique et schémas d'architecture
├── scripts/                        # Scripts d'automatisation Windows (.cmd)
│   ├── run_streaming_bronze.cmd    # Lance l'ingestion Kafka -> Bronze
│   ├── run_silver_hudi.cmd         # Lance la transformation Bronze -> Silver Hudi
│   └── run_gold_hudi.cmd           # Lance l'inférence ML -> Gold Hudi
├── src/
│   ├── ingestion/                  # Producteur Kafka (simulation des capteurs moteurs)
│   ├── spark_ml/                   # Pipeline PySpark, Apache Hudi & Machine Learning
│   │   ├── streaming_kafka_bronze.py
│   │   ├── bronze_to_silver_hudi.py
│   │   ├── train_rul_model.py
│   │   └── predict_rul_batch.py
│   └── dashboard/                  # Application de visualisation (Couche Gold)
└── README.md                       # Documentation principale du projet
```

---

## 3. Prérequis et Installation

### Prérequis
* **Docker Desktop** (avec au moins 6 Go de RAM alloués)
* **Git**
* **Python 3.9+** (pour l'exécution locale du dashboard ou des scripts producteurs)

### Démarrage de l'infrastructure

1. **Cloner le dépôt et se placer sur la branche `main` :**
   ```bash
   git clone https://github.com/nassima1993/BIGDATA-ISSE02.git
   cd BIGDATA-ISSE02
   git checkout main
   ```

2. **Démarrer tous les services Docker :**
   ```bash
   docker-compose up -d
   ```

3. **Accès aux interfaces web :**
   * **Console MinIO :** `http://localhost:9001` (Identifiants : `minioadmin` / `minioadmin`)
   * **Spark Master UI :** `http://localhost:8080`

---

## 4. Exécution du Pipeline Data & ML

### Étape 1 : Ingestion Temps Réel (Kafka $\rightarrow$ Bronze)
Capture les flux JSON depuis le topic Kafka `capteurs_moteurs` et les écrit en continu dans MinIO (`s3a://bronze/capteurs_moteurs/`).

* **Sous Windows :**
  ```cmd
  scripts\run_streaming_bronze.cmd
  ```
* *(Laisser tourner le temps d'ingérer les micro-batches, puis arrêter proprement avec `Ctrl+C`.)*

---

### Étape 2 : Nettoyage & Feature Engineering (Bronze $\rightarrow$ Silver Hudi)
Lit les données brutes de la couche Bronze, applique le typage strict, élimine les doublons, calcule les statistiques glissantes (moyennes et écarts-types par fenêtre de cycles) et effectue un `UPSERT` transactionnel **Apache Hudi** dans `s3a://silver/capteurs_moteurs_hudi/` (clé composite : `id_moteur,cycle`).

* **Sous Windows :**
  ```cmd
  scripts\run_silver_hudi.cmd
  ```

---

### Étape 3 : Entraînement du Modèle ML (Optionnel — déjà sauvegardé)
Entraîne un modèle de régression **Gradient-Boosted Trees (`GBTRegressor`)** sur l'historique de dégradation des moteurs et sauvegarde le pipeline entraîné dans MinIO (`s3a://models/rul_gbt_model/`).

```bash
docker exec -it isse02-spark-master spark-submit \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  /opt/spark-apps/spark_ml/train_rul_model.py
```

---

### Étape 4 : Inférence & Scoring (Silver $\rightarrow$ Gold Hudi)
Charge le modèle `GBTRegressor`, prédit la `RUL_predite` pour le dernier cycle de chaque moteur présent dans Silver, détermine son état de santé et met à jour la table finale **Gold Hudi** (`s3a://gold/etat_sante_moteurs_hudi/`, clé primaire : `id_moteur`).

* **Sous Windows :**
  ```cmd
  scripts\run_gold_hudi.cmd
  ```

---

## 5. Spécification de la Couche Gold (Pour le Dashboard)

La table finale `s3a://gold/etat_sante_moteurs_hudi/` expose une vue consolidée à jour par moteur :

| Colonne | Type | Description |
| :--- | :--- | :--- |
| `id_moteur` | `Integer` | Identifiant unique du moteur |
| `cycle` | `Integer` | Dernier cycle de fonctionnement enregistré |
| `RUL_predite` | `Double` | Nombre de cycles restants estimés avant panne |
| `etat_sante` | `String` | Statut calculé (`Normal`, `A surveiller`, `Critique`) |
| `timestamp_calcul` | `Timestamp` | Horodatage du calcul de prédiction |

### Seuils d'alerte métier
* **`Normal`** : `RUL_predite > 50` cycles
* **`A surveiller`** : `20 <= RUL_predite <= 50` cycles
* **`Critique`** : `RUL_predite < 20` cycles (Intervention urgente requise)

### Exemple de lecture de la table Gold en PySpark
```python
df_gold = (
    spark.read.format("hudi")
    .load("s3a://gold/etat_sante_moteurs_hudi/")
    .select("id_moteur", "cycle", "RUL_predite", "etat_sante", "timestamp_calcul")
    .orderBy("RUL_predite")
)
df_gold.show()
```

---

## 6. Répartition des Tâches (Équipe)

* **Tâche 1 — Infrastructure & Stockage :** Déploiement Docker, configuration Kafka/Zookeeper et buckets MinIO (`bronze`, `silver`, `gold`).
* **Tâche 2 — Ingestion & Simulation :** Producteur de données capteurs moteurs vers Apache Kafka.
* **Tâche 3 — Data Engineering & Machine Learning :** Streaming Kafka $\rightarrow$ Bronze, transformations ACID Apache Hudi (Silver & Gold) et modèle prédictif RUL (`GBTRegressor`).
* **Tâche 4 — Visualisation & Alerting :** Tableau de bord interactif connecté à la couche Gold pour le suivi de flotte et les alertes critiques.