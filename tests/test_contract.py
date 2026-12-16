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


def test_negative_rate_rejected():
    with pytest.raises(ValidationError):
        ForexQuoteEvent(
            pair="USD/EUR",
            base_currency="USD",
            quote_currency="EUR",
            rate=-1.5,
            event_timestamp=datetime.now(UTC),
            source="test",
        )