"""Dispatcher: queues scheduled sends and retries when due, and recovers lost work.

Safe to run several at once (see SKIP LOCKED in app/delivery.py).
"""

import asyncio
import logging

from app.config import get_settings
from app.db import create_pool
from app.delivery import dispatch_due, recover_expired
from app.workers.common import setup_logging

log = logging.getLogger("relay.dispatcher")
BATCH = 500


async def main() -> None:
    setup_logging()
    settings = get_settings()
    pool = await create_pool(settings.database_url, 1, 2)
    log.info("started")
    while True:
        due = await dispatch_due(pool, BATCH)
        lost = await recover_expired(pool, BATCH, settings.max_attempts)
        if due or lost:
            log.info("queued due=%d recovered=%d", due, lost)
        if max(due, lost) < BATCH:
            await asyncio.sleep(settings.dispatcher_poll_seconds)


if __name__ == "__main__":
    asyncio.run(main())
