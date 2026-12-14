import io
import logging
from datetime import datetime, timezone
from uuid import uuid4

import boto3
import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from src.config.settings import get_settings
from src.quality.contracts import ForexQuoteEvent

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def backfill_frankfurter(
    start_date: str = "2025-01-01", end_date: str = "2026-12-14"
) -> None:
    settings = get_settings()
    batch_id = f"backfill-{uuid4().hex[:8]}"
    records: list[dict] = []

    # Fetch USD->EUR, USD->JPY and GBP->USD from ECB via Frankfurter
    queries = [("USD", "EUR,JPY"), ("GBP", "USD")]
    with httpx.Client(timeout=30.0) as client:
        for base, symbols in queries:
            url = f"https://api.frankfurter.dev/v1/{start_date}..{end_date}?base={base}&symbols={symbols}"
            resp = client.get(url)
            resp.raise_for_status()
            rates_by_date = resp.json().get("rates", {})

            for date_str, quotes in rates_by_date.items():
                ts = datetime.fromisoformat(f"{date_str}T16:00:00+00:00")
                for quote, rate in quotes.items():
                    event = ForexQuoteEvent(
                        pair=f"{base}/{quote}",
                        base_currency=base,
                        quote_currency=quote,
                        rate=float(rate),
                        event_timestamp=ts,
                        source="frankfurter_ecb_backfill",
                        batch_id=batch_id,
                    )
                    records.append(event.model_dump(mode="json"))

    s3 = boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
    )
    ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    key = (
        f"raw_quotes/ingest_date={ingest_date}/backfill_{start_date}_{end_date}.parquet"
    )

    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(records), buf, compression="snappy")
    buf.seek(0)
    s3.put_object(Bucket=settings.s3_bronze_bucket, Key=key, Body=buf.getvalue())
    logger.info(
        "Backfilled %d historical records -> s3://%s/%s",
        len(records),
        settings.s3_bronze_bucket,
        key,
    )


if __name__ == "__main__":
    backfill_frankfurter()
