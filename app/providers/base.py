from dataclasses import dataclass
from typing import Protocol
from uuid import UUID


@dataclass(frozen=True)
class Message:
    notification_id: UUID
    tenant_id: UUID
    recipient: str
    subject: str | None
    body: str
    parse_mode: str | None
    priority: str


@dataclass(frozen=True)
class Sent:
    provider_message_id: str | None


@dataclass(frozen=True)
class Retry:
    """Temporary failure: trying again later may work."""

    error_code: str
    after_seconds: float | None = None  # Set when the provider says how long to wait.


@dataclass(frozen=True)
class Rejected:
    """Permanent failure: the same request will never work, so do not retry."""

    error_code: str


Result = Sent | Retry | Rejected


class Provider(Protocol):
    async def send(self, message: Message) -> Result: ...
