"""Outbox publisher: moves committed outbox rows to Kafka.

Rows are marked published only after the broker has acknowledged them. A crash in between
publishes them again, which is safe because delivery workers claim each notification once.
"""

import asyncio
import json
import logging

import asyncpg
from aiokafka import AIOKafkaProducer

from app.config import get_settings
from app.db import create_pool
from app.workers.common import ensure_topics, setup_logging

log = logging.getLogger("relay.publisher")
BATCH = 500

_TAKE = """
SELECT id, topic, msg_key, payload FROM outbox
WHERE published_at IS NULL ORDER BY id LIMIT $1
FOR UPDATE SKIP LOCKED
"""


async def publish_batch(pool: asyncpg.Pool, producer: AIOKafkaProducer, limit: int = BATCH) -> int:
    async with pool.acquire() as conn, conn.transaction():
        rows = await conn.fetch(_TAKE, limit)
        if not rows:
            return 0
        acks = [
            await producer.send(
                r["topic"], key=r["msg_key"].encode(), value=json.dumps(r["payload"]).encode()
            )
            for r in rows
        ]
        await asyncio.gather(*acks)  # Raises if any message was not acknowledged.
        await conn.execute(
            "UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])",
            [r["id"] for r in rows],
        )
    return len(rows)


async def main() -> None:
    setup_logging()
    settings = get_settings()
    await ensure_topics(settings.kafka_bootstrap)
    pool = await create_pool(settings.database_url, 1, 2)
    async with AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap, acks="all", enable_idempotence=True
    ) as producer:
        log.info("started")
        while True:
            count = await publish_batch(pool, producer)
            if count:
                log.info("published count=%d", count)
            if count < BATCH:
                await asyncio.sleep(settings.publisher_poll_seconds)


if __name__ == "__main__":
    asyncio.run(main())
