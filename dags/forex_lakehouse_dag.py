import logging
import os
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from src.ingestion.forex_client import get_forex_client

logger = logging.getLogger(__name__)


def on_task_failure(context: dict) -> None:
    ti = context["task_instance"]
    logger.error(
        "PIPELINE ALERT | dag=%s task=%s run_id=%s log=%s",
        ti.dag_id,
        ti.task_id,
        context.get("run_id"),
        ti.log_url,
    )


def task_ingest_quotes() -> None:
    from src.config.settings import get_settings
    from src.ingestion.forex_client import OpenERApiClient
    from src.ingestion.producer import ForexKafkaProducer

    settings = get_settings()
    #events = OpenERApiClient().fetch_quotes(settings.forex_pairs)
    #ForexKafkaProducer().publish(events)
    events = get_forex_client().fetch_quotes(settings.forex_pairs)
    ForexKafkaProducer().publish(events)
    


def task_consume_bronze() -> None:
    from src.ingestion.bronze_consumer import BronzeS3Consumer

    BronzeS3Consumer(batch_size=10).run(max_empty_polls=3)


def task_load_silver_to_warehouse() -> None:
    from src.processing.silver_to_warehouse import load_silver_to_postgres

    load_silver_to_postgres()


default_args = {
    "owner": "andrew_kyanjo",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": on_task_failure,
}

with DAG(
    dag_id="forex_lakehouse_e2e_pipeline",
    description="End-to-end Forex Lakehouse: API -> Kafka -> MinIO Bronze -> Spark Delta Silver -> Postgres -> dbt Gold",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="*/20 * * * *",  # Runs at :00, :20, :40 every hour
    catchup=False,
    max_active_runs=1,
    tags=["forex", "lakehouse", "delta", "dbt"],
) as dag:

    ingest_quotes = PythonOperator(
        task_id="ingest_forex_quotes",
        python_callable=task_ingest_quotes,
    )

    consume_bronze = PythonOperator(
        task_id="consume_to_bronze_s3",
        python_callable=task_consume_bronze,
    )

    spark_bronze_to_silver = DockerOperator(
        task_id="spark_bronze_to_silver",
        image="infra-spark-job:latest",
        working_dir="/app",
        api_version="auto",
        auto_remove="success",
        docker_url="unix://var/run/docker.sock",
        network_mode=os.getenv("DOCKER_NETWORK", "infra_default"),
        mount_tmp_dir=False,
        environment={
            "PYTHONPATH": "/app",
            "S3_ENDPOINT_URL": "http://minio:9000",
            "S3_ACCESS_KEY": os.getenv("S3_ACCESS_KEY", "minioadmin"),
            "S3_SECRET_KEY": os.getenv("S3_SECRET_KEY", "minioadmin_change_me"),
            "S3_BRONZE_BUCKET": os.getenv("S3_BRONZE_BUCKET", "forex-bronze"),
            "S3_SILVER_BUCKET": os.getenv("S3_SILVER_BUCKET", "forex-silver"),
        },
        command=(
            "/opt/spark/bin/spark-submit "
            "--jars /opt/spark/jars/delta-spark_2.12-3.2.0.jar,"
            "/opt/spark/jars/delta-storage-3.2.0.jar,"
            "/opt/spark/jars/hadoop-aws-3.3.4.jar,"
            "/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar "
            "src/processing/bronze_to_silver.py"
        ),
    )

    load_warehouse = PythonOperator(
        task_id="load_silver_to_warehouse",
        python_callable=task_load_silver_to_warehouse,
    )

    dbt_run = BashOperator(
        task_id="dbt_run_gold_marts",
        bash_command=(
            "cd /opt/airflow/project/dbt && "
            "DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true "
            "/opt/dbt-venv/bin/dbt run --profiles-dir . --project-dir ."
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test_data_quality",
        bash_command=(
            "cd /opt/airflow/project/dbt && "
            "DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true "
            "/opt/dbt-venv/bin/dbt test --profiles-dir . --project-dir ."
        ),
    )

    (
        ingest_quotes
        >> consume_bronze
        >> spark_bronze_to_silver
        >> load_warehouse
        >> dbt_run
        >> dbt_test
    )