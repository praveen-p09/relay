import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status

from app.config import Settings, get_settings
from app.deps import Pool, TenantId
from app.push import VapidSigner, is_allowed_endpoint
from app.schemas import DeviceCreate, DeviceOut, PushKeyOut

router = APIRouter(prefix="/v1", tags=["push"])
MAX_DEVICES_PER_USER = 20

# The same browser registering again updates its row, including when someone else logs in.
UPSERT_DEVICE = """
INSERT INTO devices (id, tenant_id, user_id, endpoint, p256dh, auth)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT ON CONSTRAINT devices_endpoint_uq DO UPDATE
SET user_id = EXCLUDED.user_id, p256dh = EXCLUDED.p256dh, auth = EXCLUDED.auth,
    created_at = now()
RETURNING id, user_id, created_at
"""

# One send contacts every device within a single lease, so the number must stay small.
DROP_OLDEST = """
DELETE FROM devices WHERE id IN (
    SELECT id FROM devices WHERE tenant_id = $1 AND user_id = $2
    ORDER BY created_at DESC, id OFFSET $3
)
"""

AppSettings = Annotated[Settings, Depends(get_settings)]


@router.get("/push/public-key", response_model=PushKeyOut)
async def get_public_key(settings: AppSettings) -> PushKeyOut:
    """The key a browser needs to subscribe. It is public, so no API key is required."""
    if not settings.vapid_private_key:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "push is not configured")
    signer = VapidSigner(settings.vapid_private_key, settings.vapid_subject)
    return PushKeyOut(public_key=signer.public_key)


@router.post("/devices", status_code=status.HTTP_201_CREATED, response_model=DeviceOut)
async def register_device(
    body: DeviceCreate, tenant_id: TenantId, pool: Pool, settings: AppSettings
) -> DeviceOut:
    """Call this from your backend: browsers must never see your API key."""
    subscription = body.subscription
    if not is_allowed_endpoint(subscription.endpoint, settings.push_allowed_hosts):
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, "endpoint is not a known push service"
        )
    p256dh, auth = subscription.keys.decoded()
    async with pool.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            UPSERT_DEVICE,
            uuid.uuid4(),
            tenant_id,
            body.user_id,
            subscription.endpoint,
            p256dh,
            auth,
        )
        await conn.execute(DROP_OLDEST, tenant_id, body.user_id, MAX_DEVICES_PER_USER)
    return DeviceOut(**dict(row))


@router.delete("/devices/{device_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_device(device_id: uuid.UUID, tenant_id: TenantId, pool: Pool) -> None:
    deleted = await pool.fetchval(
        "DELETE FROM devices WHERE id = $1 AND tenant_id = $2 RETURNING id", device_id, tenant_id
    )
    if deleted is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "device not found")
