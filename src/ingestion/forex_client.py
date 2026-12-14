from abc import ABC, abstractmethod
from datetime import datetime, timezone
from uuid import uuid4
import httpx

from src.quality.contracts import ForexQuoteEvent

class BaseForexClient(ABC):
    @abstractmethod
    def fetch_quotes(self, pairs: list[str]) -> list[ForexQuoteEvent]:
        """Fetch and validate quotes for the requested currency pair"""
        
class OpenERApiClient(BaseForexClient):
    """Free, keyless live rates API supporting major pairs + USD/UGX."""

    BASE_URL = "https://open.er-api.com/v6/latest"
