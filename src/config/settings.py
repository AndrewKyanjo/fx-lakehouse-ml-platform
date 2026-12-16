from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Data Sources
    twelve_data_api_key: str = Field(default="")
    forex_pairs_raw: str = Field(default="USD/EUR,GBP/USD,USD/JPY", alias="FOREX_PAIRS")

    # Kafka
    kafka_bootstrap_servers: str = Field(default="localhost:9092")
    kafka_forex_topic: str = Field(default="forex.quotes.raw")

    # S3 / MinIO
    s3_endpoint_url: str = Field(default="http://localhost:9000")
    s3_access_key: str = Field(default="minioadmin")
    s3_secret_key: str = Field(default="minioadmin_change_me")
    s3_bronze_bucket: str = Field(default="forex-bronze")
    s3_silver_bucket: str = Field(default="forex-silver")

    # Warehouse
    warehouse_target: str = Field(default="postgres")
    postgres_host: str = Field(default="localhost")
    postgres_port: int = Field(default=5432)
    postgres_db: str = Field(default="forex_dw")
    postgres_user: str = Field(default="forex_user")
    postgres_password: str = Field(default="change_me")
    gcp_project_id: str = Field(default="")

    # API Security
    api_key: str = Field(default="dev-local-api-key")

    @property
    def forex_pairs(self) -> list[str]:
        return [p.strip().upper() for p in self.forex_pairs_raw.split(",") if p.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()