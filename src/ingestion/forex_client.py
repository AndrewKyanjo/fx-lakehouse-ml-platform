from abc import ABC, abstractmethod
from datetime import UTC, datetime
from uuid import uuid4
import logging

import httpx

from src.quality.contracts import ForexQuoteEvent
from src.config.settings import get_settings

class BaseForexClient(ABC):
    @abstractmethod
    def fetch_quotes(self, pairs: list[str]) -> list[ForexQuoteEvent]:
        """Fetch and validate quotes for the requested currency pair"""


class OpenERApiClient(BaseForexClient):
    """Free, keyless live rates API supporting major pairs + USD/UGX."""

    BASE_URL = "https://open.er-api.com/v6/latest"

    def fetch_quotes(self, pairs: list[str]) -> list[ForexQuoteEvent]:
        batch_id = str(uuid4())
        events: list[ForexQuoteEvent] = []
        bases = {p.split("/")[0].upper() for p in pairs}

        with httpx.Client(timeout=15.0) as client:
            rates_by_base: dict[str, dict] = {}
            for base in bases:
                resp = client.get(f"{self.BASE_URL}/{base}")
                resp.raise_for_status()
                rates_by_base[base] = resp.json()

        for pair in pairs:
            base, quote = pair.upper().split("/")
            payload = rates_by_base[base]
            rate = payload.get("rates", {}).get(quote)
            if rate is None:
                continue

            ts = datetime.fromtimestamp(payload["time_last_update_unix"], tz=UTC)
            events.append(
                ForexQuoteEvent(
                    pair=f"{base}/{quote}",
                    base_currency=base,
                    quote_currency=quote,
                    rate=float(rate),
                    event_timestamp=ts,
                    source="open_er_api",
                    batch_id=batch_id,
                )
            )
        return events


class TwelveDataClient(BaseForexClient):
    """Live intraday Forex quotes via Twelve Data REST API (free tier)."""

    BASE_URL = "https://api.twelvedata.com/price"

    def __init__(self, api_key: str) -> None:
        self.api_key = api_key

    def fetch_quotes(self, pairs: list[str]) -> list[ForexQuoteEvent]:
        batch_id = str(uuid4())
        symbols = ",".join(p.upper() for p in pairs)

        with httpx.Client(timeout=15.0) as client:
            resp = client.get(
                self.BASE_URL,
                params={"symbol": symbols, "apikey": self.api_key},
            )
            resp.raise_for_status()
            payload = resp.json()

        # Single pair returns {"price": "..."}; multiple pairs return {"USD/EUR": {"price": "..."}, ...}
        if len(pairs) == 1 and "price" in payload:
            payload = {pairs[0].upper(): payload}

        now = datetime.now(UTC)
        events: list[ForexQuoteEvent] = []
        for pair in pairs:
            pair_upper = pair.upper()
            item = payload.get(pair_upper, {})
            if "price" not in item:
                logger.warning("Twelve Data missing price for %s: %s", pair_upper, item)
                continue

            base, quote = pair_upper.split("/")
            events.append(
                ForexQuoteEvent(
                    pair=pair_upper,
                    base_currency=base,
                    quote_currency=quote,
                    rate=float(item["price"]),
                    event_timestamp=now,
                    source="twelve_data",
                    batch_id=batch_id,
                )
            )
        return events


def get_forex_client() -> BaseForexClient:
    """Factory: use Twelve Data when API key is configured, else fall back to OpenERApiClient."""
    api_key = get_settings().twelve_data_api_key
    if api_key and api_key != "your_free_twelvedata_key_here":
        return TwelveDataClient(api_key=api_key)
    logger.warning("TWELVE_DATA_API_KEY not set; falling back to OpenERApiClient")
    return OpenERApiClient()
