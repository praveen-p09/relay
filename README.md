# Relay

A reliable, multi-tenant notification platform. Apps call one API to send push
notifications and Telegram messages; Relay handles idempotency, queuing, retries and scheduling.

> Status: Telegram and push delivery work end to end, with retries, scheduling and
> crash recovery. Email delivery and rate limits are not built yet.
> See [docs/design.md](docs/design.md) for the full design.

## Why it exists

Relay started from [AlgoAlarm](https://github.com/praveen-p09/cp-reminder-bot), a Telegram
contest reminder bot with 100+ users. AlgoAlarm lost reminders when sends failed,
could send duplicates after a partial failure, had no real rate limiting, and stopped
sending whenever its free-tier server slept. Relay fixes those problems once, for any app.

## What works today

- `POST /v1/tenants`: admin creates a tenant and gets an API key, shown once and stored as a SHA-256 hash.
- `POST /v1/notifications`: accepts a notification and returns `202`.
  - **Idempotent:** retries with the same `Idempotency-Key` return the original (`200`,
    `Idempotent-Replayed: true`). Reusing a key with a different body returns `422`.
    20 concurrent duplicates create exactly one notification (tested).
  - **Never lost:** the notification and its outbox event are written in one transaction.
- `GET /v1/notifications/{id}`: status, attempts and failure reason, scoped to the calling tenant.
- Priority lanes (`critical`, `normal`, `bulk`) mapped to separate topics and consumers.
- **Push to phones and desktops** through Web Push, with no app store or native app. One
  notification reaches all of a user's devices, and retries skip devices that already got it.
- Scheduled sends (`send_at`) up to 30 days ahead.
- Retries with backoff and jitter, then a dead-letter topic.
- **Crash-safe:** delivery is at least once. A test kills a worker mid-send: every message
  arrives, and only the one in flight arrives twice.

## Architecture

```
clients ──> Relay API ──(one transaction)──> Postgres: notifications + outbox
                                              │      ▲
                             outbox publisher │      │ dispatcher: scheduled sends,
                                              ▼      │ due retries, lost workers
                                   Kafka topics by priority
                                              ▼
                                      delivery workers ──> Telegram, Web Push
```

## Run it

With Docker:

```bash
cp .env.example .env          # set ADMIN_TOKEN and at least one channel
docker compose up --build
open http://localhost:8000/docs
```

API only, without Docker (needs Postgres 16 running locally):

```bash
uv sync
uv run python -m app.migrate
uv run uvicorn app.main:app --reload
```

Try it (send your bot a message first, and use your own chat id as `recipient`):

```bash
KEY=$(curl -s -X POST localhost:8000/v1/tenants \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H 'Content-Type: application/json' \
  -d '{"name":"algoalarm"}' | jq -r .api_key)

curl -i -X POST localhost:8000/v1/notifications \
  -H "Authorization: Bearer $KEY" -H 'Idempotency-Key: demo-1' \
  -H 'Content-Type: application/json' \
  -d '{"channel":"telegram","recipient":"123456789","body":"Contest in 1 hour"}'
# Run the same command again: 200, same id, Idempotent-Replayed: true
```

## Push notifications

1. Create a key with `uv run python -m app.push` (or `docker compose run --rm --no-deps api
   python -m app.push`). Add it to `.env` with `VAPID_SUBJECT`, then restart Relay.
2. In the browser, subscribe with the key from `GET /v1/push/public-key`.
3. From your backend, send the subscription to `POST /v1/devices` with your own `user_id`.
4. Send with `"channel": "push"` and `"recipient": "<user_id>"`.

[examples/push-demo](examples/push-demo) does all of this in one small page:

```bash
RELAY_API_KEY=rk_... uv run python examples/push-demo/server.py
# open http://localhost:8080
```

Browsers allow push only on `localhost` or HTTPS, so testing on a phone needs an HTTPS
address. On iPhone (iOS 16.4 or later) the page must be added to the Home Screen first.

## Deploy

See [docs/deploy.md](docs/deploy.md) for running Relay and AlgoAlarm on one server.

## Tests

```bash
createdb relay_test   # once
uv run pytest

# Also run the crash test, with Kafka from `docker compose up -d redpanda`
E2E_KAFKA_BOOTSTRAP=localhost:19092 uv run pytest
```

## Roadmap

- [x] Step 1: API, idempotency, outbox, publisher, Telegram worker, retries, scheduling
- [x] Push: device registration, Web Push delivery, demo app
- [ ] Step 2: per-tenant credentials, deployment, CLI, MCP server
- [ ] Step 3: per-tenant rate limits, failure webhooks, AlgoAlarm migration
- [ ] Step 4: metrics, load tests, failure drills, write-up
