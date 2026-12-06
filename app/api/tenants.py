import uuid

import asyncpg
from fastapi import APIRouter, Depends, HTTPException, status

from app.deps import Pool, require_admin
from app.schemas import TenantCreate, TenantCreated, TenantOut
from app.security import generate_api_key, hash_api_key

router = APIRouter(prefix="/v1/tenants", tags=["admin"], dependencies=[Depends(require_admin)])


@router.post("", status_code=status.HTTP_201_CREATED, response_model=TenantCreated)
async def create_tenant(body: TenantCreate, pool: Pool) -> TenantCreated:
    """Create a tenant and its first API key. The key is returned once and never again."""
    key, prefix = generate_api_key()
    async with pool.acquire() as conn, conn.transaction():
        try:
            row = await conn.fetchrow(
                "INSERT INTO tenants (id, name) VALUES ($1, $2) RETURNING id, name, created_at",
                uuid.uuid4(),
                body.name,
            )
        except asyncpg.UniqueViolationError:
            raise HTTPException(status.HTTP_409_CONFLICT, "tenant name already taken") from None
        await conn.execute(
            "INSERT INTO api_keys (id, tenant_id, key_prefix, key_hash) VALUES ($1, $2, $3, $4)",
            uuid.uuid4(),
            row["id"],
            prefix,
            hash_api_key(key),
        )
    return TenantCreated(tenant=TenantOut(**dict(row)), api_key=key)
