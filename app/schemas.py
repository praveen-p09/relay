import re
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any
from uuid import UUID

from email_validator import EmailNotValidError, validate_email
from pydantic import AwareDatetime, BaseModel, Field, field_validator, model_validator

MAX_SCHEDULE_AHEAD = timedelta(days=30)
TELEGRAM_CHAT_ID = re.compile(r"^(-?\d{1,20}|@[A-Za-z][A-Za-z0-9_]{4,31})$")


class Channel(StrEnum):
    email = "email"
    telegram = "telegram"


class Priority(StrEnum):
    critical = "critical"
    normal = "normal"
    bulk = "bulk"


class NotificationStatus(StrEnum):
    queued = "queued"
    sending = "sending"
    sent = "sent"
    failed = "failed"
    dead_lettered = "dead_lettered"


class NotificationCreate(BaseModel):
    channel: Channel
    recipient: str = Field(min_length=1, max_length=320)
    subject: str | None = Field(default=None, max_length=998)
    body: str = Field(min_length=1, max_length=4096)  # 4096 = Telegram's message limit
    priority: Priority = Priority.normal
    send_at: AwareDatetime | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("send_at")
    @classmethod
    def send_at_within_window(cls, v: datetime | None) -> datetime | None:
        if v is not None and v - datetime.now(UTC) > MAX_SCHEDULE_AHEAD:
            raise ValueError("send_at can be at most 30 days in the future")
        return v

    @field_validator("metadata")
    @classmethod
    def metadata_is_small(cls, v: dict[str, Any]) -> dict[str, Any]:
        if len(str(v)) > 4096:
            raise ValueError("metadata must be under 4 KB")
        return v

    @model_validator(mode="after")
    def recipient_matches_channel(self) -> "NotificationCreate":
        if self.channel is Channel.email:
            try:
                self.recipient = validate_email(
                    self.recipient, check_deliverability=False
                ).normalized
            except EmailNotValidError as e:
                raise ValueError(f"invalid email recipient: {e}") from e
        elif not TELEGRAM_CHAT_ID.match(self.recipient):
            raise ValueError("telegram recipient must be a numeric chat id or @channelname")
        return self

    def fingerprint_fields(self) -> dict[str, Any]:
        """Fields that define 'the same request' for idempotency checks.

        `send_at` is only included when the client set it, so a retried request that
        relies on the default ("now") still matches the original.
        """
        data = self.model_dump(mode="json")
        if self.send_at is None:
            data.pop("send_at")
        return data


class NotificationOut(BaseModel):
    id: UUID
    channel: Channel
    recipient: str
    subject: str | None
    body: str
    priority: Priority
    send_at: datetime
    status: NotificationStatus
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime


class TenantCreate(BaseModel):
    name: str = Field(min_length=2, max_length=64, pattern=r"^[a-z0-9][a-z0-9_-]*$")


class TenantOut(BaseModel):
    id: UUID
    name: str
    created_at: datetime


class TenantCreated(BaseModel):
    tenant: TenantOut
    api_key: str = Field(description="Shown once. Store it securely; Relay keeps only a hash.")
