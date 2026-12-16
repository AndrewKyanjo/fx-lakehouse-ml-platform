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


@router.get("/history/{currency_pair}", response_model=HistoryResponse)
def get_history(
    currency_pair: str,
    start_date: Annotated[date | None, Query()] = None,
    end_date: Annotated[date | None, Query()] = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 90,
):
    pair = normalize_pair(currency_pair)
    sql = text("""
        SELECT quote_date, rate, daily_return, ma_7d, ma_30d, is_outlier
        FROM forex_analytics.mart_forex_daily_summary
        WHERE pair = :pair
          AND (:start_date IS NULL OR quote_date >= :start_date)
          AND (:end_date IS NULL OR quote_date <= :end_date)
        ORDER BY quote_date DESC
        LIMIT :limit
    """)
    with get_engine().connect() as conn:
        rows = conn.execute(
            sql, {"pair": pair, "start_date": start_date, "end_date": end_date, "limit": limit}
        ).mappings().all()
    if not rows:
        raise HTTPException(status_code=404, detail=f"No history found for {pair}")
    return HistoryResponse(
        pair=pair,
        count=len(rows),
        records=[HistoryPoint(**dict(r)) for r in rows],
    )


@router.get("/analytics/volatility", response_model=list[VolatilityResponse])
def get_volatility_metrics():
    sql = text("""
        SELECT pair, latest_quote_date, latest_rate, current_30d_vol,
               historical_annualized_vol, volatility_regime,
               avg_rate_all_time, min_rate_all_time, max_rate_all_time,
               outlier_days, total_trading_days
        FROM forex_analytics.mart_forex_volatility
        ORDER BY pair ASC
    """)
    with get_engine().connect() as conn:
        rows = conn.execute(sql).mappings().all()
    return [VolatilityResponse(**dict(r)) for r in rows]