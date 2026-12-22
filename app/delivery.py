"""Delivery state machine: every change of a notification's status after creation.

queued ──claim──> sending ──> sent
  ^                  │──────> failed         (permanent, e.g. the user blocked the bot)
  │                  │──────> dead_lettered  (retries used up)
  └──retry / lease expired───┘
"""

import random
from dataclasses import dataclass
from uuid import UUID

import asyncpg

from app.outbox import enqueue, enqueue_dead_letter
from app.providers.base import Message, Rejected, Result, Retry, Sent

BACKOFF_BASE_SECONDS = 5.0
BACKOFF_MAX_SECONDS = 300.0


@dataclass(frozen=True)
class Claim:
    id: UUID
    attempt: int
    channel: str
    message: Message


# Only one worker can win this UPDATE. A redelivered Kafka message finds the row already
# sending, sent or waiting for a retry, matches nothing, and is skipped.
_CLAIM = """
UPDATE notifications
SET status = 'sending', attempts = attempts + 1, updated_at = now(),
    lease_until = now() + make_interval(secs => $2)
WHERE id = $1 AND status = 'queued' AND next_attempt_at IS NULL
RETURNING id, tenant_id, attempts, channel, recipient, subject, body, parse_mode, priority
"""

# `attempts = $2` is a fencing token: a worker that lost its lease and wakes up late
# cannot overwrite the result of the worker that replaced it.
_FINISH = """
UPDATE notifications
SET status = $3::text::notification_status, error_code = $4, provider_message_id = $5,
    next_attempt_at = now() + make_interval(secs => $6), lease_until = NULL, updated_at = now(),
    sent_at = CASE WHEN $3::text = 'sent' THEN now() END
WHERE id = $1 AND status = 'sending' AND attempts = $2
RETURNING id
"""

_LOG_ATTEMPT = """
INSERT INTO delivery_attempts (notification_id, attempt, outcome, error_code)
VALUES ($1, $2, $3, $4)
"""


async def claim(pool: asyncpg.Pool, notification_id: UUID, lease_seconds: float) -> Claim | None:
    row = await pool.fetchrow(_CLAIM, notification_id, lease_seconds)
    if row is None:
        return None
    message = Message(
        notification_id=row["id"],
        tenant_id=row["tenant_id"],
        recipient=row["recipient"],
        subject=row["subject"],
        body=row["body"],
        parse_mode=row["parse_mode"],
        priority=row["priority"],
    )
    return Claim(row["id"], row["attempts"], row["channel"], message)


def backoff_seconds(attempt: int) -> float:
    """5s, 10s, 20s... up to 5 minutes. Jitter stops failed sends retrying all at once."""
    ceiling = min(BACKOFF_MAX_SECONDS, BACKOFF_BASE_SECONDS * 2 ** (attempt - 1))
    return random.uniform(ceiling / 2, ceiling)


async def record(pool: asyncpg.Pool, claim: Claim, result: Result, max_attempts: int) -> bool:
    """Save the result of an attempt. Returns False if this worker had lost its lease."""
    error_code = provider_message_id = delay = None
    match result:
        case Sent():
            status, provider_message_id = "sent", result.provider_message_id
        case Rejected():
            status, error_code = "failed", result.error_code
        case Retry() if claim.attempt >= max_attempts:
            status, error_code = "dead_lettered", result.error_code
        case Retry():
            status, error_code = "queued", result.error_code
            delay = max(backoff_seconds(claim.attempt), float(result.after_seconds or 0))

    async with pool.acquire() as conn, conn.transaction():
        updated = await conn.fetchval(
            _FINISH, claim.id, claim.attempt, status, error_code, provider_message_id, delay
        )
        if updated is None:
            return False
        outcome = "retry" if status == "queued" else status
        await conn.execute(_LOG_ATTEMPT, claim.id, claim.attempt, outcome, error_code)
        if status == "dead_lettered":
            await enqueue_dead_letter(conn, [claim.id])
    return True


# SKIP LOCKED lets several dispatchers run at once: each takes different rows, so there is
# no leader to elect and no single point of failure.
_TAKE_DUE = """
WITH due AS (
    SELECT id FROM notifications
    WHERE status = 'queued' AND next_attempt_at <= now()
    ORDER BY next_attempt_at LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE notifications n SET next_attempt_at = NULL, updated_at = now()
FROM due WHERE n.id = due.id
RETURNING n.id
"""

_TAKE_EXPIRED = """
WITH expired AS (
    SELECT id FROM notifications
    WHERE status = 'sending' AND lease_until < now()
    ORDER BY lease_until LIMIT $1
    FOR UPDATE SKIP LOCKED
)
UPDATE notifications n
SET status = CASE WHEN n.attempts >= $2 THEN 'dead_lettered' ELSE 'queued'
             END::notification_status,
    error_code = 'worker_lost', lease_until = NULL, updated_at = now()
FROM expired WHERE n.id = expired.id
RETURNING n.id, n.attempts, n.status::text AS status
"""


async def dispatch_due(pool: asyncpg.Pool, limit: int) -> int:
    """Queue scheduled sends and retries whose time has come."""
    async with pool.acquire() as conn, conn.transaction():
        ids = [r["id"] for r in await conn.fetch(_TAKE_DUE, limit)]
        if ids:
            await enqueue(conn, ids)
    return len(ids)


async def recover_expired(pool: asyncpg.Pool, limit: int, max_attempts: int) -> int:
    """Take back notifications from workers that died mid-send.

    The provider may already have delivered them, so this is where a duplicate can happen.
    """
    async with pool.acquire() as conn, conn.transaction():
        rows = await conn.fetch(_TAKE_EXPIRED, limit, max_attempts)
        await conn.executemany(
            _LOG_ATTEMPT, [(r["id"], r["attempts"], "worker_lost", "worker_lost") for r in rows]
        )
        if retry := [r["id"] for r in rows if r["status"] == "queued"]:
            await enqueue(conn, retry)
        if dead := [r["id"] for r in rows if r["status"] == "dead_lettered"]:
            await enqueue_dead_letter(conn, dead)
    return len(rows)
