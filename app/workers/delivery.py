"""Delivery worker: reads notification ids from Kafka and sends them through a provider.

Each priority lane has its own consumer, so a backlog of bulk messages never delays a
critical one. An unexpected error stops the process; Docker restarts it, and Kafka and the
lease in Postgres make sure nothing is lost.
"""

import asyncio
import json
import logging
import sys
from uuid import UUID

import asyncpg
import httpx
from aiokafka import AIOKafkaConsumer

from app.config import Settings, get_settings
from app.db import create_pool
from app.delivery import claim, record
from app.outbox import LANE_TOPICS
from app.providers.base import Provider, Rejected, Retry
from app.providers.telegram import TelegramProvider
from app.providers.web_push import WebPushProvider
from app.push import VapidSigner
from app.workers.common import ensure_topics, setup_logging

log = logging.getLogger("relay.delivery")


def parse_notification_id(value: bytes | None) -> UUID | None:
    try:
        return UUID(json.loads(value)["notification_id"])
    except (ValueError, TypeError, KeyError, AttributeError):
        return None


async def deliver(
    pool: asyncpg.Pool, providers: dict[str, Provider], notification_id: UUID, settings: Settings
) -> None:
    claimed = await claim(pool, notification_id, settings.lease_seconds)
    if claimed is None:
        log.info("skipped id=%s (already handled or waiting)", notification_id)
        return
    provider = providers.get(claimed.channel)
    if provider is None:
        result = Rejected("channel_not_configured")
    else:
        try:
            # A hard limit on the whole send, so it always ends before the lease does.
            async with asyncio.timeout(settings.provider_timeout_seconds):
                result = await provider.send(claimed.message)
        except TimeoutError:
            result = Retry("provider_timeout")
    saved = await record(pool, claimed, result, settings.max_attempts)
    log.info(
        "attempt id=%s n=%d result=%s error=%s%s",
        claimed.id,
        claimed.attempt,
        type(result).__name__.lower(),
        getattr(result, "error_code", None),
        "" if saved else " (lease lost, result ignored)",
    )


async def consume_lane(
    lane: str, pool: asyncpg.Pool, providers: dict[str, Provider], settings: Settings
) -> None:
    async with AIOKafkaConsumer(
        LANE_TOPICS[lane],
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=f"relay-delivery-{lane}",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    ) as consumer:
        log.info("consuming lane=%s", lane)
        async for message in consumer:
            notification_id = parse_notification_id(message.value)
            if notification_id is None:
                log.error("skipped unreadable message at %s:%s", message.partition, message.offset)
            else:
                await deliver(pool, providers, notification_id, settings)
            # Commit only after the result is saved, so a crash replays this message.
            await consumer.commit()


def build_providers(
    settings: Settings, http: httpx.AsyncClient, pool: asyncpg.Pool
) -> dict[str, Provider]:
    providers: dict[str, Provider] = {}
    if settings.telegram_bot_token:
        providers["telegram"] = TelegramProvider(
            http, settings.telegram_bot_token, settings.telegram_api_base
        )
    if settings.vapid_private_key:
        signer = VapidSigner(settings.vapid_private_key, settings.vapid_subject)
        providers["push"] = WebPushProvider(http, pool, signer)
    return providers


async def main() -> None:
    setup_logging()
    settings = get_settings()
    if not (settings.telegram_bot_token or settings.vapid_private_key):
        sys.exit("No channel is set up. Add TELEGRAM_BOT_TOKEN or VAPID_PRIVATE_KEY to .env.")
    await ensure_topics(settings.kafka_bootstrap)
    pool = await create_pool(settings.database_url, 1, 5)
    async with httpx.AsyncClient(timeout=settings.provider_timeout_seconds) as http:
        providers = build_providers(settings, http, pool)
        log.info("channels=%s", ",".join(providers))
        async with asyncio.TaskGroup() as group:
            for lane in LANE_TOPICS:
                group.create_task(consume_lane(lane, pool, providers, settings))


if __name__ == "__main__":
    asyncio.run(main())
