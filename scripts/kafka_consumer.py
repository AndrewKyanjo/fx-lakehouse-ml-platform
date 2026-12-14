"""
Smoke test: consume messages from Kafka and print them.

Run in a separate terminal while the producer is running.

Usage (from repo root, with venv activated):
    python scripts/kafka_smoke_consumer.py
"""

import json
import signal

from confluent_kafka import Consumer, KafkaError

from src.config.settings import get_settings


def main():
    settings = get_settings()

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": "smoke-test-consumer",  # fixed name so offsets persist
            "auto.offset.reset": "earliest",  # start from message 0 if group is new
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([settings.kafka_forex_topic])

    print(f"Listening on topic: {settings.kafka_forex_topic}")
    print("Press Ctrl+C to stop.\n")

    running = True

    def shutdown(signum, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    try:
        while running:
            msg = consumer.poll(1.0)  # block up to 1 second
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"✗ consumer error: {msg.error()}")
                continue

            key = msg.key().decode() if msg.key() else "∅"
            value = json.loads(msg.value().decode())
            print(
                f"✓ [{msg.topic()}:{msg.partition()}@{msg.offset()}] "
                f"key={key} value={value}"
            )
    finally:
        consumer.close()
        print("\nConsumer closed.")


if __name__ == "__main__":
    main()
