import hashlib
import json
import uuid
from datetime import UTC, datetime
from typing import Annotated

from fastapi import APIRouter, Header, HTTPException, Response, status

from app.deps import Pool, TenantId
from app.outbox import enqueue
from app.schemas import NotificationCreate, NotificationOut

router = APIRouter(prefix="/v1/notifications", tags=["notifications"])

COLUMNS = (
    "id, channel, recipient, subject, body, parse_mode, priority, send_at, status, attempts, "
    "error_code, sent_at, metadata, created_at, updated_at"
)

INSERT_NOTIFICATION = f"""
INSERT INTO notifications
    (id, tenant_id, idempotency_key, request_hash, channel, recipient, subject, body,
     priority, send_at, metadata, parse_mode, next_attempt_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
ON CONFLICT ON CONSTRAINT notifications_idempotency_uq DO NOTHING
RETURNING {COLUMNS}
"""

SELECT_BY_KEY = f"""
SELECT {COLUMNS}, request_hash FROM notifications
WHERE tenant_id = $1 AND idempotency_key = $2
"""


def request_fingerprint(body: NotificationCreate) -> bytes:
    canonical = json.dumps(body.fingerprint_fields(), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).digest()


@router.post(
    "",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=NotificationOut,
    responses={
        200: {"description": "Idempotent replay: the notification created by the first request"},
        422: {"description": "Invalid body, or Idempotency-Key reused with a different body"},
    },
)
async def create_notification(
    body: NotificationCreate,
    tenant_id: TenantId,
    pool: Pool,
    response: Response,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=255)],
) -> NotificationOut:
    """Accept a notification for delivery.

    The notification row and its outbox event are written in ONE transaction, so an
    accepted notification can never be lost between the database and the queue.
    A future send gets no outbox event yet: Kafka cannot delay messages, so it waits in
    Postgres until the dispatcher queues it.
    Concurrent requests with the same Idempotency-Key are serialized by the unique
    constraint: exactly one inserts, the others read the winner's row.
    """
    fingerprint = request_fingerprint(body)
    now = datetime.now(UTC)
    send_at = body.send_at or now
    is_scheduled = send_at > now

    async with pool.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            INSERT_NOTIFICATION,
            uuid.uuid4(),
            tenant_id,
            idempotency_key,
            fingerprint,
            body.channel.value,
            body.recipient,
            body.subject,
            body.body,
            body.priority.value,
            send_at,
            body.metadata,
            body.parse_mode,
            send_at if is_scheduled else None,
        )
        if row is not None:
            if not is_scheduled:
                await enqueue(conn, [row["id"]])
            return NotificationOut(**dict(row))

    # Conflict: this key was already used by this tenant. Read the existing row.
    existing = await pool.fetchrow(SELECT_BY_KEY, tenant_id, idempotency_key)
    if existing is None:  # Only possible if the row was deleted in between.
        raise HTTPException(status.HTTP_409_CONFLICT, "conflicting request, retry")
    if bytes(existing["request_hash"]) != fingerprint:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            "Idempotency-Key was already used with a different request body",
        )
    response.status_code = status.HTTP_200_OK
    response.headers["Idempotent-Replayed"] = "true"
    data = dict(existing)
    data.pop("request_hash")
    return NotificationOut(**data)


@router.get("/{notification_id}", response_model=NotificationOut)
async def get_notification(
    notification_id: uuid.UUID, tenant_id: TenantId, pool: Pool
) -> NotificationOut:
    row = await pool.fetchrow(
        f"SELECT {COLUMNS} FROM notifications WHERE id = $1 AND tenant_id = $2",
        notification_id,
        tenant_id,
    )
    if row is None:  # Same answer for "missing" and "another tenant's": no information leak.
        raise HTTPException(status.HTTP_404_NOT_FOUND, "notification not found")
    return NotificationOut(**dict(row))
