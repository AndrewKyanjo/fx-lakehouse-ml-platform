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


@app.get("/health", tags=["System"])
def health_check():
    try:
        with get_engine().connect() as conn:
            conn.execute(text("SELECT 1"))
        return {"status": "healthy", "database": "connected"}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Database unreachable: {exc}")