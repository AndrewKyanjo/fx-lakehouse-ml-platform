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


class VolatilityResponse(BaseModel):
    pair: str
    latest_quote_date: date
    latest_rate: float
    current_30d_vol: float | None = None
    historical_annualized_vol: float | None = None
    volatility_regime: str
    avg_rate_all_time: float
    min_rate_all_time: float
    max_rate_all_time: float
    outlier_days: int
    total_trading_days: int