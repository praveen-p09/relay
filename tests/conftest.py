import os

os.environ.setdefault("DATABASE_URL", "postgresql://relay:relay@localhost:5432/relay_test")
os.environ.setdefault("ADMIN_TOKEN", "test-admin-token")

import asyncpg  # noqa: E402
import httpx  # noqa: E402
import pytest  # noqa: E402

from app.config import get_settings  # noqa: E402
from app.db import create_pool  # noqa: E402
from app.main import app  # noqa: E402
from app.migrate import migrate  # noqa: E402

ADMIN = {"Authorization": "Bearer test-admin-token"}


@pytest.fixture(scope="session")
async def pool():
    url = get_settings().database_url
    conn = await asyncpg.connect(url)
    await conn.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    await conn.close()
    await migrate(url)
    p = await create_pool(url, 2, 30)
    yield p
    await p.close()


@pytest.fixture(autouse=True)
async def clean_db(pool):
    await pool.execute("TRUNCATE tenants, outbox CASCADE")


@pytest.fixture
async def client(pool):
    app.state.pool = pool
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


async def make_tenant(client: httpx.AsyncClient, name: str) -> dict[str, str]:
    r = await client.post("/v1/tenants", json={"name": name}, headers=ADMIN)
    assert r.status_code == 201, r.text
    return {"Authorization": f"Bearer {r.json()['api_key']}"}


@pytest.fixture
async def auth(client):
    return await make_tenant(client, "algoalarm")
