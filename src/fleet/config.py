"""All runtime settings, read from environment variables (see .env.example)."""

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

REPO_ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=REPO_ROOT / ".env", extra="ignore")

    mssql_host: str = "localhost"
    mssql_port: int = 1433
    mssql_sa_password: str = ""
    mssql_dw_db: str = "fleet_dw"
    mssql_ops_db: str = "fleet_ops"
    mssql_etl_user: str = "fleet_etl"
    mssql_etl_password: str = ""
    mssql_reader_user: str = "fleet_reader"
    mssql_reader_password: str = ""

    trino_host: str = "localhost"
    trino_port: int = 8080

    redis_url: str = "redis://localhost:6379/0"

    minio_endpoint: str = "http://localhost:9000"
    minio_access_key: str = "minioadmin"
    minio_secret_key: str = ""
    lake_bucket: str = "lake"

    api_key: str = ""
    anthropic_api_key: str = ""
    agent_model: str = "claude-sonnet-5-5"

    metrics_path: Path = REPO_ROOT / "semantic" / "metrics.yaml"


@lru_cache
def get_settings() -> Settings:
    return Settings()
