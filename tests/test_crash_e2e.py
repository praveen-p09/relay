"""Kills a real worker in the middle of a send, against real Kafka and Postgres.

Shows both halves of at-least-once delivery: every accepted notification arrives, and the
one that was in flight during the crash arrives twice.
"""

import asyncio
import os
import subprocess
import sys
from collections import Counter

import pytest
import uvicorn
from fastapi import FastAPI, Request

from app.config import get_settings
from tests.test_notifications import TG, idem

KAFKA = os.environ.get("E2E_KAFKA_BOOTSTRAP")
pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(not KAFKA, reason="set E2E_KAFKA_BOOTSTRAP to run"),
]
TOTAL = 30
CRASH_ON = 10
PORT = 18081


async def test_worker_crash_loses_nothing(client, pool, auth):
    received: list[str] = []
    mid_send = asyncio.Event()
    fake_telegram = FastAPI()

    @fake_telegram.post("/bottest/sendMessage")
    async def send_message(request: Request):
        received.append((await request.json())["chat_id"])
        if len(received) == CRASH_ON:
            # Delivered, but the worker never hears back: the worst moment to crash.
            mid_send.set()
            await asyncio.sleep(3)
        return {"ok": True, "result": {"message_id": len(received)}}

    server = uvicorn.Server(uvicorn.Config(fake_telegram, port=PORT, log_level="warning"))
    serving = asyncio.create_task(server.serve())
    env = os.environ | {
        "DATABASE_URL": get_settings().database_url,
        "KAFKA_BOOTSTRAP": KAFKA,
        "TELEGRAM_BOT_TOKEN": "test",
        "TELEGRAM_API_BASE": f"http://127.0.0.1:{PORT}",
        "PROVIDER_TIMEOUT_SECONDS": "5",
        "LEASE_SECONDS": "6",
    }
    processes: list[subprocess.Popen] = []

    def start(name: str) -> subprocess.Popen:
        p = subprocess.Popen([sys.executable, "-m", f"app.workers.{name}"], env=env)
        processes.append(p)
        return p

    try:
        for i in range(TOTAL):
            r = await client.post(
                "/v1/notifications",
                json={**TG, "recipient": str(1000 + i)},
                headers=idem(f"crash-{i}", auth),
            )
            assert r.status_code == 202

        start("publisher")
        start("dispatcher")
        worker = start("delivery")
        await asyncio.wait_for(mid_send.wait(), 45)
        worker.kill()
        worker.wait()
        start("delivery")

        async with asyncio.timeout(60):
            while (
                await pool.fetchval("SELECT count(*) FROM notifications WHERE status = 'sent'")
                < TOTAL
            ):
                await asyncio.sleep(0.2)
    finally:
        for p in processes:
            p.kill()
            p.wait()
        server.should_exit = True
        await serving

    counts = Counter(received)
    assert set(counts) == {str(1000 + i) for i in range(TOTAL)}  # Nothing lost.
    in_flight = received[CRASH_ON - 1]
    assert {r: n for r, n in counts.items() if n > 1} == {in_flight: 2}  # One duplicate.
