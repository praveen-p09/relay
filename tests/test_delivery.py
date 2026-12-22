import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest

from app.config import Settings
from app.delivery import backoff_seconds, claim, dispatch_due, record, recover_expired
from app.providers.base import Rejected, Retry, Sent
from app.workers.delivery import deliver, parse_notification_id
from app.workers.publisher import publish_batch
from tests.test_notifications import TG, idem

MAX = 3


@pytest.fixture
async def nid(client, auth) -> UUID:
    r = await client.post("/v1/notifications", json=TG, headers=idem("k1", auth))
    return UUID(r.json()["id"])


async def get(pool, nid):
    return await pool.fetchrow("SELECT * FROM notifications WHERE id = $1", nid)


async def outbox_topics(pool):
    return [r["topic"] for r in await pool.fetch("SELECT topic FROM outbox ORDER BY id")]


async def test_only_one_worker_can_claim(pool, nid):
    claims = await asyncio.gather(*(claim(pool, nid, 60) for _ in range(20)))
    assert len([c for c in claims if c]) == 1


async def test_success_is_visible_in_api_and_never_sent_again(client, pool, auth, nid):
    c = await claim(pool, nid, 60)
    assert await record(pool, c, Sent("42"), MAX)
    body = (await client.get(f"/v1/notifications/{nid}", headers=auth)).json()
    assert (body["status"], body["attempts"], body["error_code"]) == ("sent", 1, None)
    assert body["sent_at"]
    assert await claim(pool, nid, 60) is None


async def test_permanent_failure_is_not_retried(client, pool, auth, nid):
    await record(pool, await claim(pool, nid, 60), Rejected("recipient_blocked"), MAX)
    body = (await client.get(f"/v1/notifications/{nid}", headers=auth)).json()
    assert (body["status"], body["error_code"]) == ("failed", "recipient_blocked")
    assert await claim(pool, nid, 60) is None
    assert await dispatch_due(pool, 10) == 0


async def test_retry_waits_then_is_queued_again(pool, nid):
    await record(pool, await claim(pool, nid, 60), Retry("rate_limited", 100), MAX)
    row = await get(pool, nid)
    assert row["status"] == "queued"
    assert row["next_attempt_at"] - row["updated_at"] == timedelta(seconds=100)
    assert await claim(pool, nid, 60) is None  # A duplicate Kafka message cannot skip the wait.
    assert await dispatch_due(pool, 10) == 0

    await pool.execute("UPDATE notifications SET next_attempt_at = now()")
    assert await dispatch_due(pool, 10) == 1
    assert await outbox_topics(pool) == ["notifications.normal"] * 2
    assert (await claim(pool, nid, 60)).attempt == 2


async def test_dead_letter_after_max_attempts(pool, nid):
    for _ in range(MAX):
        await record(pool, await claim(pool, nid, 60), Retry("provider_error"), MAX)
        await pool.execute("UPDATE notifications SET next_attempt_at = now()")
        await dispatch_due(pool, 10)
    row = await get(pool, nid)
    assert (row["status"], row["attempts"]) == ("dead_lettered", MAX)
    assert (await outbox_topics(pool))[-1] == "notifications.dead"
    outcomes = await pool.fetch("SELECT outcome FROM delivery_attempts ORDER BY attempt")
    assert [r["outcome"] for r in outcomes] == ["retry", "retry", "dead_lettered"]


async def test_lost_worker_is_recovered_and_cannot_overwrite(pool, nid):
    stale = await claim(pool, nid, 60)
    assert await recover_expired(pool, 10, MAX) == 0  # The lease is still valid.
    await pool.execute("UPDATE notifications SET lease_until = now() - interval '1 second'")
    assert await recover_expired(pool, 10, MAX) == 1
    fresh = await claim(pool, nid, 60)
    assert fresh.attempt == 2
    assert not await record(pool, stale, Retry("provider_timeout"), MAX)
    assert await record(pool, fresh, Sent("1"), MAX)
    assert (await get(pool, nid))["status"] == "sent"


async def test_message_that_keeps_killing_workers_is_dead_lettered(pool, nid):
    for _ in range(MAX):
        assert await claim(pool, nid, -1)
        await recover_expired(pool, 10, MAX)
    row = await get(pool, nid)
    assert (row["status"], row["error_code"]) == ("dead_lettered", "worker_lost")
    assert (await outbox_topics(pool))[-1] == "notifications.dead"


async def test_scheduled_send_waits_in_postgres(client, pool, auth):
    send_at = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    r = await client.post(
        "/v1/notifications", json={**TG, "send_at": send_at}, headers=idem("s", auth)
    )
    assert r.status_code == 202
    assert await outbox_topics(pool) == []
    assert await dispatch_due(pool, 10) == 0
    await pool.execute("UPDATE notifications SET next_attempt_at = now()")
    # Several dispatchers at once still queue it exactly once.
    assert sum(await asyncio.gather(*(dispatch_due(pool, 10) for _ in range(5)))) == 1
    assert await outbox_topics(pool) == ["notifications.normal"]


async def test_channel_without_provider_fails_visibly(pool, nid):
    await deliver(pool, {}, nid, Settings())
    row = await get(pool, nid)
    assert (row["status"], row["error_code"]) == ("failed", "channel_not_configured")


class FakeProducer:
    def __init__(self, fail=False):
        self.fail, self.sent = fail, []

    async def send(self, topic, key, value):
        ack = asyncio.get_running_loop().create_future()
        if self.fail:
            ack.set_exception(ConnectionError("broker down"))
        else:
            self.sent.append((topic, key, value))
            ack.set_result(None)
        return ack


async def test_publisher_marks_rows_only_after_broker_ack(pool, nid):
    with pytest.raises(ConnectionError):
        await publish_batch(pool, FakeProducer(fail=True))
    assert await pool.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 1

    producer = FakeProducer()
    assert await publish_batch(pool, producer) == 1
    topic, key, value = producer.sent[0]
    assert (topic, key) == ("notifications.normal", b"123456789")
    assert parse_notification_id(value) == nid
    assert await publish_batch(pool, producer) == 0


def test_unreadable_messages_are_detected():
    for bad in (None, b"", b"not json", b"[]", b"{}", b'{"notification_id": 5}'):
        assert parse_notification_id(bad) is None


def test_backoff_grows_and_is_capped():
    assert 2.5 <= backoff_seconds(1) <= 5
    assert 10 <= backoff_seconds(3) <= 20
    assert 150 <= backoff_seconds(50) <= 300


async def test_parse_mode(client, auth):
    markdown = {**TG, "parse_mode": "MarkdownV2"}
    r = await client.post("/v1/notifications", json=markdown, headers=idem("p", auth))
    assert r.json()["parse_mode"] == "MarkdownV2"
    r = await client.post("/v1/notifications", json=TG, headers=idem("p", auth))
    assert r.status_code == 422  # Same key, different formatting.
    email = {"channel": "email", "recipient": "a@example.com", "body": "x", "parse_mode": "HTML"}
    r = await client.post("/v1/notifications", json=email, headers=idem("e", auth))
    assert r.status_code == 422
