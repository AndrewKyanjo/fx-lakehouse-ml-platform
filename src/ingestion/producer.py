import logging

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from src.config.settings import get_settings
from src.ingestion.forex_client import OpenERApiClient
from src.quality.contracts import ForexQuoteEvent
from src.ingestion.forex_client import get_forex_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def ensure_topics(
    bootstrap_servers: str, topics: list[str], num_partitions: int = 3
) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = admin.list_topics(timeout=10).topics
    to_create = [
        NewTopic(t, num_partitions=num_partitions, replication_factor=1)
        for t in topics
        if t not in existing
    ]
    if not to_create:
        return
    futures = admin.create_topics(to_create)
    for topic, future in futures.items():
        try:
            future.result()
            logger.info("Created topic: %s (%d partitions)", topic, num_partitions)
        except Exception as exc:
            logger.warning("Topic %s creation skipped: %s", topic, exc)


class ForexKafkaProducer:
    def __init__(self) -> None:
        self.settings = get_settings()
        ensure_topics(
            self.settings.kafka_bootstrap_servers,
            [self.settings.kafka_forex_topic, "forex.quotes.dlq"],
        )
        self.producer = Producer(
            {
                "bootstrap.servers": self.settings.kafka_bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
            }
        )

    def _on_delivery(self, err, msg) -> None:
        if err:
            logger.error("Delivery failed: %s", err)
        else:
            logger.info(
                "Acked %s[%d]@%d key=%s",
                msg.topic(),
                msg.partition(),
                msg.offset(),
                msg.key().decode(),
            )

    def publish(self, events: list[ForexQuoteEvent]) -> None:
        for event in events:
            self.producer.produce(
                topic=self.settings.kafka_forex_topic,
                key=event.pair.encode("utf-8"),
                value=event.model_dump_json().encode("utf-8"),
                on_delivery=self._on_delivery,
            )
        self.producer.flush(timeout=15)


if __name__ == "__main__":
    settings = get_settings()
    #client = OpenERApiClient()
    #events = client.fetch_quotes(settings.forex_pairs)
    #ForexKafkaProducer().publish(events)
    
    events = get_forex_client().fetch_quotes(settings.forex_pairs)
    ForexKafkaProducer().publish(events)
