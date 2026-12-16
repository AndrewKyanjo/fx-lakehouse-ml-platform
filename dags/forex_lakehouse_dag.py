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
