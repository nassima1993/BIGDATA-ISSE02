from datetime import datetime
import os
from airflow import DAG
from airflow.operators.empty import EmptyOperator

from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount
PROJECT_PATH = r"C:\Users\dell\BIGDATA-ISSE02"

SPARK_IMAGE = "apache/spark:3.5.3"

DOCKER_NETWORK = "bigdata-isse02_default"

MINIO_ENDPOINT = "http://minio:9000"



def create_spark_task(task_id, command):
    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        working_dir="/opt/project",
        command=command,
        docker_url="unix://var/run/docker.sock",
        network_mode=DOCKER_NETWORK,
        auto_remove="success",
        mount_tmp_dir=False,
        mounts=[
            Mount(
                source=PROJECT_PATH,
                target="/opt/project",
                type="bind",
                read_only=True,
            ),
            Mount(
                source="isse02_ivy_cache",
                target="/tmp/ivy",
                type="volume",
            ),
        ],
               environment={
            "MINIO_ROOT_USER": os.environ["MINIO_ROOT_USER"],
            "MINIO_ROOT_PASSWORD": os.environ["MINIO_ROOT_PASSWORD"],
            "MINIO_ENDPOINT": MINIO_ENDPOINT,
            "POSTGRES_DB": os.environ["POSTGRES_DB"],
            "POSTGRES_USER": os.environ["POSTGRES_USER"],
            "POSTGRES_PASSWORD": os.environ["POSTGRES_PASSWORD"],
        },
    )


with DAG(
    dag_id="predictive_maintenance",
    description="Orchestration du projet de maintenance prédictive",
    start_date=datetime(2026, 12, 4),
    schedule=None,
    catchup=False,
    tags=["bigdata", "maintenance"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    end = EmptyOperator(
        task_id="end"
        
    )
    bronze_to_silver = create_spark_task(
        task_id="bronze_to_silver",
        command=[
            "/opt/spark/bin/spark-submit",
            "--conf", "spark.jars.ivy=/tmp/ivy",
            "--packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0",
            "/opt/project/src/spark_ml/bronze_to_silver_hudi.py",
        ],
    )
    silver_to_gold = create_spark_task(
        task_id="silver_to_gold",
        command=[
            "bash",
            "-c",
            "python3 -c 'import numpy' 2>/dev/null || pip install --no-cache-dir --target=/tmp/ivy/pylibs numpy && PYTHONPATH=/tmp/ivy/pylibs /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy --packages org.apache.hadoop:hadoop-aws:3.3.4,org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 /opt/project/src/spark_ml/predict_rul_batch.py",
        ],
    )
    gold_to_postgres = create_spark_task(
        task_id="gold_to_postgres",
        command=[
            "/opt/spark/bin/spark-submit",
            "--conf", "spark.jars.ivy=/tmp/ivy",
            "--packages",
            "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.postgresql:postgresql:42.7.4",
            "/opt/project/src/spark_ml/gold_to_postgres.py",
        ],
    )
    start >> bronze_to_silver >> silver_to_gold >> gold_to_postgres >> end