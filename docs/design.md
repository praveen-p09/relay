# Relay: design doc

Status: v0.1 (step 1). Owner: you. Last updated: 2026-12-06.

## 1. Problem

Apps need to notify users by email, Telegram and push. Doing it inline inside each app
leads to the same bugs every time. AlgoAlarm, a Telegram contest reminder bot with 100+
users, shows all of them:

- Sends are fire-and-forget, and a reminder is marked sent even when the provider
  rejected it. Failures are never retried.
- If the "sent" record fails to save after sending, the next run sends again (duplicates).
- There is no real rate limiting, so large batches can exceed the provider's limit.
- Scheduling runs inside one web process, so a second instance would double-send and a
  sleeping instance sends nothing.

Relay is one service that apps call to send notifications reliably, so every app gets
retries, deduplication, rate limiting and scheduling without building them.

## 2. Requirements

### Functional

1. A tenant (an app) authenticates with an API key and sends a notification with one call.
2. Channels: email and Telegram first. The design leaves room for more.
3. Clients may retry safely: the same `Idempotency-Key` never creates a second notification.
4. Scheduled sends (`send_at`) and priorities (`critical`, `normal`, `bulk`).
5. Delivery status per notification is readable through the API.
6. Fan-out to a topic with many subscribers (step 2).
7. Per-recipient preferences and quiet hours (step 2).

### Non-functional

| Property | Target |
| --- | --- |
| API latency | p99 under 50 ms for `POST /v1/notifications` (it only writes to the database) |
| Durability | An accepted notification (202) is never lost, even if a process crashes right after |
| Delivery semantics | At least once to the provider, with deduplication so users see it once |
| Throughput | 1,000 notifications per second at peak on one small VM (to be measured with k6) |
| Availability | API keeps accepting while providers are down; work queues up and drains later |

### Out of scope for v1

SMS, multi-region, billing, a template editor.

## 3. Capacity estimate

Design target: 10 million notifications a day.

- Average rate: 10,000,000 / 86,400 ≈ 116 per second. Peak at 10x ≈ 1,200 per second.
- Row size: about 1 KB per notification (payload, metadata, indexes) plus about 200 bytes
  per delivery attempt.
- Storage: about 10 GB a day. Keeping 7 days of hot data is about 70 GB, which fits the
  200 GB disk. Older rows move to cold storage or get deleted.
- The log (Redpanda): at 1 KB a message and 1,200 per second, about 1.2 MB/s. One broker
  handles this easily.

These numbers get checked against real k6 results in step 3.

## 4. API

All endpoints are under `/v1`. Tenants authenticate with `Authorization: Bearer <api key>`.

### Create a notification

```
POST /v1/notifications
Idempotency-Key: 6f1c...   (required, max 255 chars)

{
  "channel": "telegram",          // "email" | "telegram"
  "recipient": "123456789",       // email address or Telegram chat id
  "subject": "Contest in 1 hour", // email only, optional
  "body": "Codeforces Round 1000 starts at 8:05 PM",
  "priority": "normal",           // "critical" | "normal" | "bulk"
  "send_at": "2026-12-07T14:05:00Z", // optional, default now
  "metadata": {"contest_id": 1000}   // optional, echoed back
}

202 Accepted
{ "id": "…", "status": "queued", "created_at": "…", … }
```

Idempotency rules (the same model Stripe uses):

| Situation | Response |
| --- | --- |
| New key | `202`, notification created |
| Same key, same body | `200`, the original notification, header `Idempotent-Replayed: true` |
| Same key, different body | `422`, because the client reused a key by mistake |
| Two identical requests at the same moment | Exactly one row; both get the same notification |

### Read a notification

```
GET /v1/notifications/{id}   → 200 with status, or 404 if it belongs to another tenant
```

### Admin: create a tenant

```
POST /v1/tenants   (Authorization: Bearer <ADMIN_TOKEN>)
{ "name": "algoalarm" }
→ 201 { "tenant": {…}, "api_key": "rk_…" }   // the key is shown once
```

## 5. Data model (PostgreSQL)

```
tenants        (id uuid pk, name unique, created_at)
api_keys       (id uuid pk, tenant_id fk, key_prefix, key_hash unique, created_at, revoked_at)
notifications  (id uuid pk, tenant_id fk, idempotency_key, request_hash,
                channel, recipient, subject, body, priority, send_at, status,
                metadata jsonb, created_at, updated_at,
                unique (tenant_id, idempotency_key))
outbox         (id bigserial pk, topic, msg_key, payload jsonb, created_at, published_at)
```

Key decisions:

- **API keys are stored as SHA-256 hashes**, never in plain text. A fast hash is fine here
  because keys are 32 random bytes, so brute force is not possible (unlike passwords, which
  need bcrypt or argon2). The prefix lets support identify a key without seeing it.
- **Idempotency is enforced by the database**, with a unique constraint on
  `(tenant_id, idempotency_key)` and `INSERT … ON CONFLICT DO NOTHING`. Checking first and
  inserting second would race; the constraint cannot.
- **`request_hash`** is a SHA-256 of the canonical JSON body, used to detect a reused key
  with a different body.

## 6. Architecture

```
clients ──> Relay API ──(one transaction)──> Postgres: notifications + outbox
                                                  │
                                    outbox publisher (step 2)
                                                  ▼
                                   Redpanda topics by priority
                                                  ▼
                       channel workers (consumer group) ──> Resend / Telegram
                              │            │
                         Redis rate   delivery_attempts,
                         limits       retries, dead-letter topic
```

### Why a transactional outbox

The API has to do two things: save the notification and put it on the queue. If it writes
to Postgres and then publishes to Redpanda, a crash between the two loses the message
(saved but never sent). Publishing first and saving second can send a message the API
then reports as failed. This is the dual-write problem.

Relay writes the notification **and** an outbox row in the same Postgres transaction. A
separate publisher reads unpublished outbox rows, publishes them to Redpanda and marks
them published. If it crashes in between, it publishes again on restart, which is safe
because workers deduplicate by notification id. Result: nothing accepted is ever lost,
and duplicates are handled downstream.

### Why scheduling does not live in the web process

Scheduled work tied to request traffic stops when the process sleeps (Render's free
tier sleeps after 15 minutes idle) and runs twice when there are two instances. Relay's
scheduler is its own process, with a Redis lease so only one instance acts as leader.

## 7. Tradeoffs to discuss

| Decision | Alternative | Why this choice |
| --- | --- | --- |
| Redpanda (Kafka API) | Redis Streams, RabbitMQ | Partitions, consumer groups and replay are the concepts interviewers ask about; Redis Streams is the fallback if memory is tight |
| At-least-once plus dedup | Exactly-once | True exactly-once across an external provider is not possible; dedup by notification id gives the same user experience |
| Outbox | Publish directly from the API | Removes the dual-write failure at the cost of a little latency before sending |
| Raw SQL with asyncpg | An ORM | Every query is visible and easy to explain; the schema is small |
| SHA-256 key hashes | bcrypt | Keys are high-entropy random values, so a slow hash adds latency without adding security |

## 8. Roadmap

1. Step 1 (this doc): API, tenants, API keys, idempotent send, outbox, tests, CI.
2. Step 1, weekend 2: outbox publisher, workers, retries, dead-letter topic, status updates.
3. Step 2: scheduling, priorities, rate limits, fan-out, preferences, dashboard.
4. Step 3: deploy, observability, load tests, failure drills, AlgoAlarm migration.
5. Step 4: engagement experiment and interview kit.
