import logging
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from src.config.settings import get_settings
from src.ingestion.forex_client import OpenERApiClient
from src.quality.contracts import ForexQuoteEvent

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
