import json
from uuid import UUID

import http_ece
import httpx
import pytest
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from py_vapid import Vapid02

from app.config import Settings, get_settings
from app.main import app
from app.providers.web_push import WebPushProvider
from app.push import VapidSigner, b64url_encode, generate_private_key, is_allowed_endpoint
from app.workers.delivery import deliver
from tests.conftest import make_tenant
from tests.test_notifications import idem

PUSH = {"channel": "push", "recipient": "user-1", "subject": "Hi", "body": "Namaste 🙏"}
AUTH_SECRET = b"0123456789abcdef"
DEVICE_KEY = ec.generate_private_key(ec.SECP256R1())
P256DH = DEVICE_KEY.public_key().public_bytes(Encoding.X962, PublicFormat.UncompressedPoint)
SIGNER = VapidSigner(generate_private_key(), "mailto:ops@example.com")


def device(name="a", user_id="user-1", endpoint=None, p256dh=P256DH):
    keys = {"p256dh": b64url_encode(p256dh), "auth": b64url_encode(AUTH_SECRET)}
    endpoint = endpoint or f"https://fcm.googleapis.com/fcm/send/{name}"
    return {"user_id": user_id, "subscription": {"endpoint": endpoint, "keys": keys}}


async def register(client, auth, *names, **kwargs):
    for name in names:
        r = await client.post("/v1/devices", json=device(name, **kwargs), headers=auth)
        assert r.status_code == 201, r.text


@pytest.fixture
def send(client, pool, auth):
    """Create a notification (once per key) and run one delivery attempt."""

    async def _send(handler, key="p1"):
        r = await client.post("/v1/notifications", json=PUSH, headers=idem(key, auth))
        nid = UUID(r.json()["id"])
        await pool.execute("UPDATE notifications SET next_attempt_at = NULL WHERE id = $1", nid)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            provider = WebPushProvider(http, pool, SIGNER)
            await deliver(pool, {"push": provider}, nid, Settings())
        r = await client.get(f"/v1/notifications/{nid}", headers=auth)
        return r.json()["status"], r.json()["error_code"]

    return _send


def respond(codes, calls):
    """A fake push service: `codes` maps a device name to its response status."""

    def handler(request):
        name = request.url.path.rsplit("/", 1)[-1]
        calls.append(name)
        return httpx.Response(codes.get(name, 201))

    return handler


async def test_device_can_decrypt_the_signed_message(client, auth, send):
    await register(client, auth, "a")
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(201)

    assert await send(handler) == ("sent", None)
    plain = http_ece.decrypt(
        seen[0].content, private_key=DEVICE_KEY, auth_secret=AUTH_SECRET, version="aes128gcm"
    )
    payload = json.loads(plain)
    assert (payload["title"], payload["body"]) == ("Hi", "Namaste 🙏")
    assert Vapid02.verify(seen[0].headers["Authorization"])
    assert seen[0].headers["Urgency"] == "normal"


async def test_retry_only_goes_to_devices_that_missed_it(client, auth, send):
    await register(client, auth, "phone", "laptop")
    calls = []
    assert await send(respond({"laptop": 503}, calls)) == ("queued", "provider_error")
    assert sorted(calls) == ["laptop", "phone"]
    calls.clear()
    assert await send(respond({}, calls)) == ("sent", None)
    assert calls == ["laptop"]


async def test_dead_devices_are_removed(client, pool, auth, send):
    await register(client, auth, "old", "new")
    calls = []
    assert await send(respond({"old": 410}, calls)) == ("sent", None)
    endpoints = [r["endpoint"] for r in await pool.fetch("SELECT endpoint FROM devices")]
    assert endpoints == ["https://fcm.googleapis.com/fcm/send/new"]


async def test_user_without_devices_fails_visibly(client, auth, send):
    calls = []
    assert await send(respond({}, calls)) == ("failed", "no_devices")
    await register(client, auth, "a")
    assert await send(respond({"a": 404}, calls), key="p2") == ("failed", "no_devices")


async def test_only_the_right_user_and_tenant_are_notified(client, auth, send):
    other = await make_tenant(client, "other")
    await register(client, auth, "mine")
    await register(client, auth, "someone-else", user_id="user-2")
    await register(client, other, "other-tenant")
    calls = []
    assert await send(respond({}, calls)) == ("sent", None)
    assert calls == ["mine"]


async def test_registering_again_moves_the_device(client, pool, auth):
    await register(client, auth, "a")
    await register(client, auth, "a", user_id="user-2")
    assert [r["user_id"] for r in await pool.fetch("SELECT user_id FROM devices")] == ["user-2"]


async def test_only_the_newest_devices_are_kept(client, pool, auth):
    await register(client, auth, *[f"d{i}" for i in range(22)])
    names = {r["endpoint"].rsplit("/", 1)[-1] for r in await pool.fetch("SELECT * FROM devices")}
    assert names == {f"d{i}" for i in range(2, 22)}


async def test_device_can_be_removed_only_by_its_tenant(client, auth):
    other = await make_tenant(client, "other")
    r = await client.post("/v1/devices", json=device(), headers=auth)
    url = f"/v1/devices/{r.json()['id']}"
    assert (await client.delete(url, headers=other)).status_code == 404
    assert (await client.delete(url, headers=auth)).status_code == 204


@pytest.mark.parametrize(
    "url",
    [
        "http://fcm.googleapis.com/x",
        "https://169.254.169.254/latest/meta-data",
        "https://localhost/x",
        "https://fcm.googleapis.com.evil.com/x",
        "https://evilpush.apple.com.example/x",
        "https://notpush.apple.com/x",
        "https://fcm.googleapis.com@evil.com/x",
        "https://fcm.googleapis.com:8443/x",
        "https://[bad/x",
    ],
)
async def test_unknown_endpoints_are_refused(client, auth, url):
    r = await client.post("/v1/devices", json=device(endpoint=url), headers=auth)
    assert r.status_code == 422


def test_real_push_services_are_allowed():
    hosts = get_settings().push_allowed_hosts
    for host in ("fcm.googleapis.com", "updates.push.services.mozilla.com", "web.push.apple.com"):
        assert is_allowed_endpoint(f"https://{host}/abc", hosts)


async def test_unusable_keys_are_refused(client, auth):
    not_on_curve = b"\x04" + b"\x01" * 64
    r = await client.post("/v1/devices", json=device(p256dh=not_on_curve), headers=auth)
    assert r.status_code == 422


async def test_oversized_push_is_refused(client, auth):
    big = {**PUSH, "body": "न" * 1200}  # 1,200 characters, but 3,600 bytes.
    r = await client.post("/v1/notifications", json=big, headers=idem("big", auth))
    assert r.status_code == 422


async def test_public_key(client):
    try:
        app.dependency_overrides[get_settings] = lambda: Settings(vapid_private_key="")
        assert (await client.get("/v1/push/public-key")).status_code == 404
        key = generate_private_key()
        configured = Settings(vapid_private_key=key, vapid_subject="mailto:ops@example.com")
        app.dependency_overrides[get_settings] = lambda: configured
        r = await client.get("/v1/push/public-key")
        assert r.json()["public_key"] == VapidSigner(key, "mailto:x@example.com").public_key
    finally:
        app.dependency_overrides.clear()
