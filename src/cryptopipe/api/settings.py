from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class ApiSettings(BaseSettings):
    """`CRYPTO_API_*` environment variables; Kafka and Cassandra come from `cryptopipe.config.Settings`."""

    model_config = SettingsConfigDict(env_prefix="CRYPTO_API_", extra="ignore")

    redis_url: str = ""  # empty = run without Redis
    trino_host: str = "localhost"
    trino_port: int = 8080
    trino_catalog: str = "lake"
    trino_timeout_s: float = 30
    cors_origins: str = ""  # comma separated; the deployed web app shares the API's origin and needs none
    publish_per_second: float = 4  # live price updates per symbol (cryptopipe.api.publisher)
