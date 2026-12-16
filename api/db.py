import os
from functools import lru_cache

from sqlalchemy import Engine, create_engine

from src.config.settings import get_settings


@lru_cache
def get_engine() -> Engine:
    s = get_settings()
    reader_user = os.getenv("POSTGRES_READER_USER", s.postgres_user)
    reader_pass = os.getenv("POSTGRES_READER_PASSWORD", s.postgres_password)
    url = (
        f"postgresql+psycopg2://{reader_user}:{reader_pass}"
        f"@{s.postgres_host}:{s.postgres_port}/{s.postgres_db}"
    )
    return create_engine(url, pool_pre_ping=True, pool_size=5, max_overflow=10)