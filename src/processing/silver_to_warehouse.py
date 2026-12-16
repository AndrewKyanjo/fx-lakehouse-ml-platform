import logging

from deltalake import DeltaTable
from sqlalchemy import create_engine, inspect, text

from src.config.settings import get_settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def load_silver_to_postgres() -> None:
    s = get_settings()
    storage_options = {
        "AWS_ENDPOINT_URL": s.s3_endpoint_url,
        "AWS_ACCESS_KEY_ID": s.s3_access_key,
        "AWS_SECRET_ACCESS_KEY": s.s3_secret_key,
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }

    delta_uri = f"s3://{s.s3_silver_bucket}/forex_quotes_silver"
    dt = DeltaTable(delta_uri, storage_options=storage_options)
    df = dt.to_pandas()
    logger.info("Read %d rows from Silver Delta table (version %d)", len(df), dt.version())

    conn_str = (
        f"postgresql+psycopg2://{s.postgres_user}:{s.postgres_password}"
        f"@{s.postgres_host}:{s.postgres_port}/{s.postgres_db}"
    )
    engine = create_engine(conn_str)

    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS silver;"))
        if inspect(conn).has_table("forex_quotes", schema="silver"):
            conn.execute(text("TRUNCATE TABLE silver.forex_quotes;"))

    df.to_sql(
        name="forex_quotes",
        con=engine,
        schema="silver",
        if_exists="append",
        index=False,
        method="multi",
        chunksize=500,
    )
    logger.info("Loaded %d rows -> silver.forex_quotes", len(df))


if __name__ == "__main__":
    load_silver_to_postgres()