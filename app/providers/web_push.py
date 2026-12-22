import asyncio
from dataclasses import dataclass
from uuid import UUID

import asyncpg
import httpx

from app.providers.base import Message, Rejected, Result, Retry, Sent
from app.push import VapidSigner, build_payload, encrypt

URGENCY = {"critical": "high", "normal": "normal", "bulk": "low"}
# How long the push service keeps a message for a phone that is offline.
TTL_SECONDS = 24 * 3600

_DEVICES = """
SELECT id, endpoint, p256dh, auth FROM devices d
WHERE tenant_id = $1 AND user_id = $2 AND NOT EXISTS (
    SELECT 1 FROM push_receipts r WHERE r.notification_id = $3 AND r.device_id = d.id
)
"""
_HAS_RECEIPT = "SELECT EXISTS (SELECT 1 FROM push_receipts WHERE notification_id = $1)"
_ADD_RECEIPT = """
INSERT INTO push_receipts (notification_id, device_id) VALUES ($1, $2) ON CONFLICT DO NOTHING
"""


@dataclass(frozen=True)
class Gone:
    """The user removed the app or turned notifications off on this device."""


class WebPushProvider:
    """Sends one notification to all of a user's devices.

    Each success is saved as it happens. If one device fails and the notification is
    retried, the devices that already have it are skipped.
    """

    def __init__(self, client: httpx.AsyncClient, pool: asyncpg.Pool, signer: VapidSigner) -> None:
        self._client = client
        self._pool = pool
        self._signer = signer

    async def send(self, message: Message) -> Result:
        devices = await self._pool.fetch(
            _DEVICES, message.tenant_id, message.recipient, message.notification_id
        )
        results = await asyncio.gather(*(self._send_to_device(message, d) for d in devices))

        retries = [r for r in results if isinstance(r, Retry)]
        if retries:
            wait = max((r.after_seconds or 0 for r in retries), default=0)
            return Retry(retries[0].error_code, wait or None)
        if await self._pool.fetchval(_HAS_RECEIPT, message.notification_id):
            return Sent(None)
        rejected = [r for r in results if isinstance(r, Rejected)]
        return rejected[0] if rejected else Rejected("no_devices")

    async def _send_to_device(self, message: Message, device: asyncpg.Record) -> Result | Gone:
        payload = build_payload(str(message.notification_id), message.subject, message.body)
        headers = {
            "Authorization": self._signer.authorization(device["endpoint"]),
            "Content-Encoding": "aes128gcm",
            "Content-Type": "application/octet-stream",
            "TTL": str(TTL_SECONDS),
            "Urgency": URGENCY[message.priority],
        }
        try:
            response = await self._client.post(
                device["endpoint"],
                content=encrypt(payload, device["p256dh"], device["auth"]),
                headers=headers,
            )
        except httpx.TimeoutException:
            return Retry("provider_timeout")
        except httpx.TransportError:
            return Retry("provider_unreachable")

        result = _classify(response)
        if isinstance(result, Sent):
            await self._save_receipt(message.notification_id, device["id"])
        elif isinstance(result, Gone):
            await self._pool.execute("DELETE FROM devices WHERE id = $1", device["id"])
        return result

    async def _save_receipt(self, notification_id: UUID, device_id: UUID) -> None:
        await self._pool.execute(_ADD_RECEIPT, notification_id, device_id)


def _classify(response: httpx.Response) -> Result | Gone:
    code = response.status_code
    if response.is_success:
        return Sent(None)
    if code in (404, 410):
        return Gone()
    if code == 429:
        retry_after = response.headers.get("Retry-After", "")
        return Retry("rate_limited", float(retry_after) if retry_after.isdecimal() else None)
    if code in (401, 403):
        # Our signing key is wrong, not the message. Retry so a fix can save it.
        return Retry("provider_auth")
    if code in (400, 413):
        return Rejected("invalid_message")
    return Retry("provider_error")
