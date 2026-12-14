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

    def _flush_parquet(self, records: list[dict]) -> str:
        ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        key = f"raw_quotes/ingest_date={ingest_date}/batch_{uuid4().hex[:12]}.parquet"

        table = pa.Table.from_pylist(records)
        buffer = io.BytesIO()
        pq.write_table(table, buffer, compression="snappy")
        buffer.seek(0)

        self.s3.put_object(
            Bucket=self.settings.s3_bronze_bucket,
            Key=key,
            Body=buffer.getvalue(),
        )
        logger.info(
            "Wrote %d records -> s3://%s/%s",
            len(records),
            self.settings.s3_bronze_bucket,
            key,
        )
        return key

    def run(self, max_empty_polls: int = 5) -> None:
        self.consumer.subscribe([self.settings.kafka_forex_topic])
        buffer: list[dict] = []
        empty_polls = 0

        try:
            while empty_polls < max_empty_polls:
                msg = self.consumer.poll(timeout=2.0)
                if msg is None:
                    empty_polls += 1
                    continue
                if msg.error():
                    logger.error("Consumer error: %s", msg.error())
                    continue

                empty_polls = 0
                try:
                    event = ForexQuoteEvent.model_validate_json(msg.value())
                    buffer.append(event.model_dump(mode="json"))
                except ValidationError as exc:
                    logger.warning("Invalid payload -> DLQ: %s", exc)
                    self.dlq.produce(
                        "forex.quotes.dlq", key=msg.key(), value=msg.value()
                    )
                    self.dlq.flush()
                    continue

                if len(buffer) >= self.batch_size:
                    self._flush_parquet(buffer)
                    self.consumer.commit(asynchronous=False)
                    buffer.clear()

            if buffer:
                self._flush_parquet(buffer)
                self.consumer.commit(asynchronous=False)
        finally:
            self.consumer.close()


if __name__ == "__main__":
    BronzeS3Consumer(batch_size=10).run()
