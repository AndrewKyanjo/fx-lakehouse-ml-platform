from datetime import date

from pydantic import BaseModel


class LatestQuoteResponse(BaseModel):
    pair: str
    quote_date: date
    rate: float
    daily_return: float | None = None
    ma_7d: float | None = None
    ma_30d: float | None = None
    annualized_vol_30d: float | None = None
    source: str


class HistoryPoint(BaseModel):
    quote_date: date
    rate: float
    daily_return: float | None = None
    ma_7d: float | None = None
    ma_30d: float | None = None
    is_outlier: bool


class HistoryResponse(BaseModel):
    pair: str
    count: int
    records: list[HistoryPoint]
