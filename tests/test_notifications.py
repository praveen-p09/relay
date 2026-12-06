import asyncio
from datetime import UTC, datetime, timedelta

from tests.conftest import make_tenant

TG = {"channel": "telegram", "recipient": "123456789", "body": "Codeforces Round starts in 1h"}


def idem(key: str, auth: dict[str, str]) -> dict[str, str]:
    return {**auth, "Idempotency-Key": key}


async def test_send_requires_api_key(client):
    r = await client.post("/v1/notifications", json=TG, headers={"Idempotency-Key": "k"})
    assert r.status_code == 401
    bad = {"Authorization": "Bearer rk_nope_nope", "Idempotency-Key": "k"}
    assert (await client.post("/v1/notifications", json=TG, headers=bad)).status_code == 401


async def test_send_requires_idempotency_key(client, auth):
    r = await client.post("/v1/notifications", json=TG, headers=auth)
    assert r.status_code == 422


async def test_send_accepts_and_writes_outbox_in_same_transaction(client, pool, auth):
    r = await client.post("/v1/notifications", json=TG, headers=idem("k1", auth))
    assert r.status_code == 202
    body = r.json()
    assert body["status"] == "queued"
    assert body["priority"] == "normal"

    outbox = await pool.fetch("SELECT topic, msg_key, payload FROM outbox")
    assert len(outbox) == 1
    assert outbox[0]["topic"] == "notifications.normal"
    assert outbox[0]["msg_key"] == "123456789"
    assert outbox[0]["payload"]["notification_id"] == body["id"]


async def test_replay_with_same_body_returns_original(client, pool, auth):
    first = await client.post("/v1/notifications", json=TG, headers=idem("k1", auth))
    again = await client.post("/v1/notifications", json=TG, headers=idem("k1", auth))
    assert again.status_code == 200
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json()["id"] == first.json()["id"]
    assert await pool.fetchval("SELECT count(*) FROM notifications") == 1
    assert await pool.fetchval("SELECT count(*) FROM outbox") == 1


async def test_reusing_key_with_different_body_is_rejected(client, auth):
    await client.post("/v1/notifications", json=TG, headers=idem("k1", auth))
    r = await client.post(
        "/v1/notifications", json={**TG, "body": "different"}, headers=idem("k1", auth)
    )
    assert r.status_code == 422
    assert "different request body" in r.json()["detail"]


async def test_concurrent_duplicates_create_exactly_one(client, pool, auth):
    """20 identical requests at once (a client retrying aggressively) -> one notification."""
    responses = await asyncio.gather(
        *[client.post("/v1/notifications", json=TG, headers=idem("race", auth)) for _ in range(20)]
    )
    codes = sorted(r.status_code for r in responses)
    assert codes.count(202) == 1 and codes.count(200) == 19
    assert len({r.json()["id"] for r in responses}) == 1
    assert await pool.fetchval("SELECT count(*) FROM notifications") == 1
    assert await pool.fetchval("SELECT count(*) FROM outbox") == 1


async def test_tenants_are_isolated(client, auth):
    other = await make_tenant(client, "other-app")
    mine = await client.post("/v1/notifications", json=TG, headers=idem("same", auth))
    theirs = await client.post("/v1/notifications", json=TG, headers=idem("same", other))
    assert theirs.status_code == 202  # Same key in another tenant is a different request.
    assert theirs.json()["id"] != mine.json()["id"]
    r = await client.get(f"/v1/notifications/{mine.json()['id']}", headers=other)
    assert r.status_code == 404


async def test_get_notification(client, auth):
    created = (await client.post("/v1/notifications", json=TG, headers=idem("k", auth))).json()
    r = await client.get(f"/v1/notifications/{created['id']}", headers=auth)
    assert r.status_code == 200
    assert r.json() == created


async def test_priority_routes_to_its_topic(client, pool, auth):
    body = {**TG, "priority": "critical"}
    await client.post("/v1/notifications", json=body, headers=idem("k", auth))
    assert await pool.fetchval("SELECT topic FROM outbox") == "notifications.critical"


async def test_email_is_validated_and_normalized(client, auth):
    bad = {"channel": "email", "recipient": "not-an-email", "body": "hi"}
    assert (
        await client.post("/v1/notifications", json=bad, headers=idem("a", auth))
    ).status_code == 422
    good = {"channel": "email", "recipient": "Someone@Example.com", "body": "hi"}
    r = await client.post("/v1/notifications", json=good, headers=idem("b", auth))
    assert r.status_code == 202
    assert r.json()["recipient"] == "Someone@example.com"


async def test_telegram_recipient_is_validated(client, auth):
    bad = {**TG, "recipient": "hello world"}
    r = await client.post("/v1/notifications", json=bad, headers=idem("a", auth))
    assert r.status_code == 422


async def test_send_at_must_be_timezone_aware_and_within_30_days(client, auth):
    naive = {**TG, "send_at": "2030-01-01T10:00:00"}
    assert (
        await client.post("/v1/notifications", json=naive, headers=idem("a", auth))
    ).status_code == 422
    far = {**TG, "send_at": (datetime.now(UTC) + timedelta(days=31)).isoformat()}
    assert (
        await client.post("/v1/notifications", json=far, headers=idem("b", auth))
    ).status_code == 422
    soon = {**TG, "send_at": (datetime.now(UTC) + timedelta(hours=1)).isoformat()}
    assert (
        await client.post("/v1/notifications", json=soon, headers=idem("c", auth))
    ).status_code == 202


async def test_healthz(client):
    assert (await client.get("/healthz")).json() == {"status": "ok"}
