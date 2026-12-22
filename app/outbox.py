"""Writing to the outbox. Always call these inside the transaction that changes the state."""

from collections.abc import Sequence
from uuid import UUID

import asyncpg

LANES = ("critical", "normal", "bulk")
LANE_TOPICS = {lane: f"notifications.{lane}" for lane in LANES}
DEAD_LETTER_TOPIC = "notifications.dead"

# The recipient is the partition key, so one recipient's messages share a partition.
_ENQUEUE = """
INSERT INTO outbox (topic, msg_key, payload)
SELECT 'notifications.' || priority, recipient,
       jsonb_build_object('notification_id', id, 'tenant_id', tenant_id, 'channel', channel)
FROM notifications WHERE id = ANY($1::uuid[])
ORDER BY send_at, created_at
"""

_DEAD_LETTER = """
INSERT INTO outbox (topic, msg_key, payload)
SELECT $2, recipient,
       jsonb_build_object('notification_id', id, 'tenant_id', tenant_id, 'channel', channel,
                          'attempts', attempts, 'error_code', error_code)
FROM notifications WHERE id = ANY($1::uuid[])
"""


async def enqueue(conn: asyncpg.Connection, ids: Sequence[UUID]) -> None:
    await conn.execute(_ENQUEUE, ids)


async def enqueue_dead_letter(conn: asyncpg.Connection, ids: Sequence[UUID]) -> None:
    await conn.execute(_DEAD_LETTER, ids, DEAD_LETTER_TOPIC)
