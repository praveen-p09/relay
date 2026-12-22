from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from app.api import devices, notifications, tenants
from app.config import get_settings
from app.db import create_pool


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    app.state.pool = await create_pool(
        settings.database_url, settings.db_pool_min, settings.db_pool_max
    )
    try:
        yield
    finally:
        await app.state.pool.close()


app = FastAPI(
    title="Relay",
    version="0.1.0",
    description="A reliable, multi-tenant notification platform.",
    lifespan=lifespan,
)
app.include_router(tenants.router)
app.include_router(notifications.router)
app.include_router(devices.router)


@app.get("/healthz", tags=["ops"])
async def healthz() -> dict[str, str]:
    try:
        await app.state.pool.fetchval("SELECT 1")
    except Exception as e:
        raise HTTPException(503, "database unavailable") from e
    return {"status": "ok"}
