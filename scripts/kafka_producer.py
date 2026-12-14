"""
Smoke test: produce random Forex-like quotes to Kafka at random intervals.

This is a throwaway diagnostic script to verify Kafka connectivity.
It is NOT part of the production ingestion pipeline.

Usage (from repo root, with venv activated):
    python scripts/kafka_smoke_producer.py
"""

import json
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

from src.config.settings import get_settings

# Base rates so the numbers look plausible rather than totally random
BASE_RATES = {
    "USD/EUR": 0.92,
    "GBP/USD": 1.27,
    "USD/JPY": 149.5,
    "USD/UGX": 3750.0,
    "EUR/GBP": 0.86,
}


def make_message() -> dict:
    """Generate one fake Forex quote payload (the shape your real pipeline will use)."""
    pair = random.choice(list(BASE_RATES))
    rate = round(BASE_RATES[pair] * random.uniform(0.98, 1.02), 5)
    return {
        "pair": pair,
        "rate": rate,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "source": "smoke_test",
        "batch_id": f"smoke-{int(time.time())}",
    }


def delivery_report(err, msg):
    """confluent-kafka calls this once the broker acknowledges (or rejects) a message."""
    if err is not None:
        print(f"  ✗ DELIVERY FAILED: {err}")
    else:
        print(
            f"  ✓ acked  topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}"
        )


def main():
    settings = get_settings()
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})

    print(f"Broker : {settings.kafka_bootstrap_servers}")
    print(f"Topic  : {settings.kafka_forex_topic}")
    print("Sending one message every 2–6 seconds. Press Ctrl+C to stop.\n")

    sent = 0
    try:
        while True:
            payload = make_message()
            producer.produce(
                topic=settings.kafka_forex_topic,
                key=payload["pair"],  # partition key
                value=json.dumps(payload),
                callback=delivery_report,
            )
            producer.poll(0)  # fire delivery callbacks
            sent += 1
            print(f"[{sent:03d}] produced {payload['pair']} @ {payload['rate']}")

            delay = random.uniform(2, 6)
            print(f"       sleeping {delay:.1f}s ...\n")
            time.sleep(delay)

    except KeyboardInterrupt:
        print("\nCtrl+C received — shutting down.")
    finally:
        leftover = producer.flush(10)  # wait up to 10s for undelivered messages
        print(f"Done. Sent {sent} messages. Unflushed: {leftover} (should be 0).")


if __name__ == "__main__":
    main()
