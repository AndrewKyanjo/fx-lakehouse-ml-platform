from fastapi import FastAPI, HTTPException
from sqlalchemy import text

from api.db import get_engine
from api.routes.forex import router as forex_router

app = FastAPI(
    title="Forex Lakehouse Analytics API",
    version="1.0.0",
    description="Serves Gold-layer Forex data marts built via Kafka, MinIO, PySpark/Delta Lake, dbt, and Airflow.",
)
app.include_router(forex_router)
