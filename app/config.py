from functools import lru_cache

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql://relay:relay@localhost:5432/relay"
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap: str = "localhost:19092"
    admin_token: str = "dev-admin-token"
    db_pool_min: int = 2
    db_pool_max: int = 20

    telegram_bot_token: str = ""
    telegram_api_base: str = "https://api.telegram.org"

    # Create the key with `python -m app.push`. Changing it invalidates every registered device.
    vapid_private_key: str = ""
    # Sent to push services so they can reach you: "mailto:you@example.com" or your site's URL.
    vapid_subject: str = ""
    push_allowed_hosts: list[str] = [
        "fcm.googleapis.com",  # Chrome, Edge on Android, Samsung Internet
        "push.services.mozilla.com",  # Firefox
        "push.apple.com",  # Safari
        "notify.windows.com",  # Edge on Windows
    ]

    provider_timeout_seconds: float = 10
    lease_seconds: float = 60
    max_attempts: int = 6
    publisher_poll_seconds: float = 0.2
    dispatcher_poll_seconds: float = 1

    @model_validator(mode="after")
    def lease_outlives_a_send(self) -> "Settings":
        # Otherwise a slow but healthy worker loses its lease and the message is sent twice.
        if self.lease_seconds <= self.provider_timeout_seconds:
            raise ValueError("lease_seconds must be greater than provider_timeout_seconds")
        return self

    @model_validator(mode="after")
    def push_has_a_contact(self) -> "Settings":
        if self.vapid_private_key and not self.vapid_subject.startswith(("mailto:", "https://")):
            raise ValueError("vapid_subject must be a mailto: or https: contact")
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()
