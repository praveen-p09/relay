# Relay

A reliable, multi-tenant notification platform. Apps call one API to send email and
Telegram messages; Relay handles idempotency, queuing, retries, rate limits and scheduling.

> Status: step 1 of 4. The API, tenants, API keys, idempotent sends and the
> transactional outbox work and are tested. Workers and delivery come next.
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
- `GET /v1/notifications/{id}`: status, scoped to the calling tenant.
- Priority lanes (`critical`, `normal`, `bulk`) mapped to separate topics.

## Architecture

```
clients ──> Relay API ──(one transaction)──> Postgres: notifications + outbox
                                                  │  outbox publisher
                                                  ▼
                                   Redpanda topics by priority
                                                  ▼
                       channel workers ──> Resend (email) / Telegram
```

## Run it

With Docker:

```bash
cp .env.example .env          # set ADMIN_TOKEN
docker compose up --build
open http://localhost:8000/docs
```

Without Docker (needs Postgres 16 running locally):

```bash
uv sync
uv run python -m app.migrate
uv run uvicorn app.main:app --reload
```

Try it:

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

## Tests

```bash
createdb relay_test   # once
uv run pytest
```

## Roadmap

- [x] Step 1a: API, tenants, API keys, idempotent send, transactional outbox, CI
- [ ] Step 1b: outbox publisher, email and Telegram workers, retries, dead-letter topic
- [ ] Step 2: scheduling, rate limits, fan-out, preferences, dashboard
- [ ] Step 3: deployment, observability, load tests, failure drills, AlgoAlarm migration
- [ ] Step 4: engagement experiment, write-up
