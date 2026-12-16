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
