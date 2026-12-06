from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql://relay:relay@localhost:5432/relay"
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap: str = "localhost:19092"
    admin_token: str = "dev-admin-token"
    db_pool_min: int = 2
    db_pool_max: int = 20


@lru_cache
def get_settings() -> Settings:
    return Settings()
