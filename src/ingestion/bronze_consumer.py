import io
import logging
from datetime import datetime, timezone
from uuid import uuid4

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer
from pydantic import ValidationError

from src.config.settings import get_settings
from src.quality.contracts import ForexQuoteEvent

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


class BronzeS3Consumer:
    def __init__(self, batch_size: int = 10) -> None:
        self.settings = get_settings()
        self.batch_size = batch_size

        self.s3 = boto3.client(
            "s3",
            endpoint_url=self.settings.s3_endpoint_url,
            aws_access_key_id=self.settings.s3_access_key,
            aws_secret_access_key=self.settings.s3_secret_key,
        )
        self._ensure_bucket(self.settings.s3_bronze_bucket)

        self.consumer = Consumer(
            {
                "bootstrap.servers": self.settings.kafka_bootstrap_servers,
                "group.id": "forex-bronze-s3-sink",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self.dlq = Producer(
            {"bootstrap.servers": self.settings.kafka_bootstrap_servers}
        )

    def _ensure_bucket(self, bucket: str) -> None:
        try:
            self.s3.head_bucket(Bucket=bucket)
        except ClientError:
            self.s3.create_bucket(Bucket=bucket)
            logger.info("Created S3/MinIO bucket: %s", bucket)
