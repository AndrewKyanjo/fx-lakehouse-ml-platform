from datetime import datetime, timezone
from uuid import uuid4
from pydantic import BaseModel, Field, field_validator


class ForexQuoteEvent(BaseModel):
    pair: str = Field(..., pattern=r"^[A-Z]{3}/[A-Z]{3}$")
    base_currency: str = Field(..., min_length=3, max_length=3)
    quote_currency: str = Field(..., min_length=3, max_length=3)
    rate: float = Field(..., gt=0)
    event_timestamp: datetime
    source: str
    batch_id: str = Field(default_factory=lambda: str(uuid4()))
    ingested_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    @field_validator("pair", "base_currency", "quote_currency")
    @classmethod
    def uppercase_codes(cls, v: str) -> str:
        return v.strip().upper()
