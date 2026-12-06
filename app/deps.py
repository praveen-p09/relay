from typing import Annotated
from uuid import UUID

import asyncpg
from fastapi import Depends, Header, HTTPException, Request, status

from app.config import Settings, get_settings
from app.security import constant_time_equals, hash_api_key


def get_pool(request: Request) -> asyncpg.Pool:
    return request.app.state.pool


Pool = Annotated[asyncpg.Pool, Depends(get_pool)]


def _bearer(authorization: str | None) -> str:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED,
            "missing bearer token",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return authorization.removeprefix("Bearer ").strip()


async def current_tenant(pool: Pool, authorization: Annotated[str | None, Header()] = None) -> UUID:
    key = _bearer(authorization)
    tenant_id = await pool.fetchval(
        "SELECT tenant_id FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL",
        hash_api_key(key),
    )
    if tenant_id is None:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "invalid or revoked API key")
    return tenant_id


def require_admin(
    settings: Annotated[Settings, Depends(get_settings)],
    authorization: Annotated[str | None, Header()] = None,
) -> None:
    if not constant_time_equals(_bearer(authorization), settings.admin_token):
        raise HTTPException(status.HTTP_403_FORBIDDEN, "admin token required")


TenantId = Annotated[UUID, Depends(current_tenant)]
