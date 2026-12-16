from datetime import date

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from typing import Annotated

from api.auth import verify_api_key
from api.db import get_engine
from api.schema import HistoryPoint, HistoryResponse, LatestQuoteResponse, VolatilityResponse

router = APIRouter(prefix="/api/v1", tags=["Forex Analytics"], dependencies=[Depends(verify_api_key)])


def normalize_pair(raw_pair: str) -> str:
    cleaned = raw_pair.strip().upper().replace("-", "/")
    if len(cleaned) != 7 or "/" not in cleaned:
        raise HTTPException(status_code=400, detail="Pair must be formatted like USD-EUR or USD/EUR")
    return cleaned


@router.get("/latest/{currency_pair}", response_model=LatestQuoteResponse)
def get_latest_rate(currency_pair: str):
    pair = normalize_pair(currency_pair)
    sql = text("""
        SELECT pair, quote_date, rate, daily_return, ma_7d, ma_30d, annualized_vol_30d, source
        FROM forex_analytics.mart_forex_daily_summary
        WHERE pair = :pair
        ORDER BY quote_date DESC
        LIMIT 1
    """)
    with get_engine().connect() as conn:
        row = conn.execute(sql, {"pair": pair}).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail=f"No quotes found for {pair}")
    return dict(row)
