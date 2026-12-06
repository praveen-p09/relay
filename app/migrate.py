"""Tiny SQL migration runner: applies migrations/*.sql in order, each exactly once.

Kept deliberately simple so every schema change is plain, reviewable SQL.
"""

import asyncio
from pathlib import Path

import asyncpg

from app.config import get_settings

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"
LOCK_ID = 7_265_311  # Arbitrary constant: an advisory lock so two instances never migrate at once.


async def migrate(database_url: str) -> list[str]:
    conn = await asyncpg.connect(database_url)
    applied_now: list[str] = []
    try:
        await conn.execute("SELECT pg_advisory_lock($1)", LOCK_ID)
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        done = {r["name"] for r in await conn.fetch("SELECT name FROM schema_migrations")}
        for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
            if path.name in done:
                continue
            async with conn.transaction():
                await conn.execute(path.read_text())
                await conn.execute("INSERT INTO schema_migrations (name) VALUES ($1)", path.name)
            applied_now.append(path.name)
    finally:
        await conn.execute("SELECT pg_advisory_unlock($1)", LOCK_ID)
        await conn.close()
    return applied_now


if __name__ == "__main__":
    applied = asyncio.run(migrate(get_settings().database_url))
    print(f"Applied {len(applied)} migration(s): {', '.join(applied) or 'none'}")
