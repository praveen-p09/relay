from tests.conftest import ADMIN


async def test_create_tenant_requires_admin(client):
    assert (await client.post("/v1/tenants", json={"name": "x1"})).status_code == 401
    bad = {"Authorization": "Bearer wrong"}
    assert (await client.post("/v1/tenants", json={"name": "x1"}, headers=bad)).status_code == 403


async def test_create_tenant_returns_key_once_and_stores_only_hash(client, pool):
    r = await client.post("/v1/tenants", json={"name": "algoalarm"}, headers=ADMIN)
    assert r.status_code == 201
    key = r.json()["api_key"]
    assert key.startswith("rk_")
    stored = await pool.fetchrow("SELECT key_prefix, key_hash FROM api_keys")
    assert key.split("_")[1] == stored["key_prefix"]
    assert key.encode() not in bytes(stored["key_hash"])


async def test_duplicate_tenant_name_conflicts(client):
    await client.post("/v1/tenants", json={"name": "dup"}, headers=ADMIN)
    r = await client.post("/v1/tenants", json={"name": "dup"}, headers=ADMIN)
    assert r.status_code == 409


async def test_revoked_key_is_rejected(client, pool, auth):
    await pool.execute("UPDATE api_keys SET revoked_at = now()")
    r = await client.get("/v1/notifications/00000000-0000-0000-0000-000000000000", headers=auth)
    assert r.status_code == 401
