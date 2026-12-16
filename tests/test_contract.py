from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from src.quality.contracts import ForexQuoteEvent


def test_valid_quote_normalizes_uppercase():
    event = ForexQuoteEvent(
        pair="usd/eur",
        base_currency="usd",
        quote_currency="eur",
        rate=0.92,
        event_timestamp=datetime.now(UTC),
        source="test",
    )
    assert event.pair == "USD/EUR"
    assert event.base_currency == "USD"
