"""A tiny app that uses Relay for push notifications. For local demos only: no login.

RELAY_API_KEY=rk_... uv run python examples/push-demo/server.py
open http://localhost:8080
"""

import os
import uuid
from pathlib import Path

import httpx
import uvicorn
from fastapi import FastAPI, Request, Response
from fastapi.staticfiles import StaticFiles

HERE = Path(__file__).parent
USER_ID = "demo-user"  # A real app would use the id of the logged-in user.
relay = httpx.AsyncClient(
    base_url=os.environ.get("RELAY_URL", "http://localhost:8000"),
    headers={"Authorization": f"Bearer {os.environ['RELAY_API_KEY']}"},
)
app = FastAPI()


def forward(r: httpx.Response) -> Response:
    return Response(r.content, r.status_code, media_type="application/json")


@app.get("/api/public-key")
async def public_key() -> Response:
    return forward(await relay.get("/v1/push/public-key"))


@app.post("/api/subscribe")
async def subscribe(request: Request) -> Response:
    body = {"user_id": USER_ID, "subscription": await request.json()}
    return forward(await relay.post("/v1/devices", json=body))


@app.post("/api/notify")
async def notify() -> Response:
    body = {
        "channel": "push",
        "recipient": USER_ID,
        "subject": "Hello from Relay",
        "body": "This went through the outbox, Kafka and a delivery worker.",
        "priority": "critical",
    }
    key = {"Idempotency-Key": str(uuid.uuid4())}
    return forward(await relay.post("/v1/notifications", json=body, headers=key))


@app.get("/api/status/{notification_id}")
async def get_status(notification_id: uuid.UUID) -> Response:
    return forward(await relay.get(f"/v1/notifications/{notification_id}"))


app.mount("/", StaticFiles(directory=HERE / "static", html=True))

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8080)
