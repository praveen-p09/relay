# Relay: design doc

Status: v0.3 (push added). Last updated: 2026-12-22.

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
2. Channels: Telegram and push (Web Push), then email. The design leaves room for more.
3. Clients may retry safely: the same `Idempotency-Key` never creates a second notification.
4. Scheduled sends (`send_at`) and priorities (`critical`, `normal`, `bulk`).
5. Delivery status per notification is readable through the API.
6. Fan-out to a topic with many subscribers (later).
7. Per-recipient preferences and quiet hours (later).

### Non-functional

| Property | Target |
| --- | --- |
| API latency | p99 under 50 ms for `POST /v1/notifications` (it only writes to the database) |
| Durability | An accepted notification (202) is never lost, even if a process crashes right after |
| Delivery semantics | At least once. Duplicates are possible only in the small window described in section 6 |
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

These numbers get checked against real k6 results in step 4.

## 4. API

All endpoints are under `/v1`. Tenants authenticate with `Authorization: Bearer <api key>`.

### Create a notification

```
POST /v1/notifications
Idempotency-Key: 6f1c...   (required, max 255 chars)

{
  "channel": "telegram",          // "telegram" | "push" | "email"
  "recipient": "123456789",       // Telegram chat id, email address, or your user id for push
  "subject": "Contest in 1 hour", // email subject or push title, optional
  "body": "Codeforces Round 1000 starts at 8:05 PM",
  "parse_mode": "MarkdownV2",     // Telegram only, optional: "MarkdownV2" | "HTML"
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

`status`, `attempts` and `error_code` tell the client what happened. A permanent failure
such as `recipient_blocked` is how AlgoAlarm will know to remove a user who blocked the
bot. Polling is enough to start; a webhook per tenant comes with the migration (step 3).

### Push devices

```
GET    /v1/push/public-key     → 200 { "public_key": "…" }   (no API key: it is public)
POST   /v1/devices             { "user_id": "…", "subscription": { …from the browser… } }
DELETE /v1/devices/{id}        → 204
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
                metadata jsonb, created_at, updated_at, parse_mode,
                attempts, next_attempt_at, lease_until, error_code,
                provider_message_id, sent_at,
                unique (tenant_id, idempotency_key))
outbox         (id bigserial pk, topic, msg_key, payload jsonb, created_at, published_at)
delivery_attempts (notification_id fk, attempt, outcome, error_code, created_at,
                   pk (notification_id, attempt))
devices        (id uuid pk, tenant_id fk, user_id, endpoint, p256dh, auth, created_at,
                unique (tenant_id, endpoint))
push_receipts  (notification_id fk, device_id, created_at, pk (notification_id, device_id))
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
                                              │      ▲
                             outbox publisher │      │ dispatcher: scheduled sends,
                                              ▼      │ due retries, lost workers
                                   Kafka topics by priority
                                              ▼
                                      delivery workers ──> Telegram, Web Push
```

### Why a transactional outbox

The API has to do two things: save the notification and put it on the queue. If it writes
to Postgres and then publishes to Redpanda, a crash between the two loses the message
(saved but never sent). Publishing first and saving second can send a message the API
then reports as failed. This is the dual-write problem.

Relay writes the notification **and** an outbox row in the same Postgres transaction. A
separate publisher reads unpublished outbox rows, publishes them to Redpanda and marks
them published. If it crashes in between, it publishes again on restart, which is safe
because a worker must claim a notification in Postgres before sending it.

### Scheduling and retries

Kafka cannot hold a message until a given time, so waiting happens in Postgres.
`next_attempt_at` is set for a future `send_at` and after a temporary failure. When the
time comes, the dispatcher clears it and writes an outbox row in one transaction. Rows are
taken with `FOR UPDATE SKIP LOCKED`, so several dispatchers can run and each row is
queued once.

Retries back off from about 5 seconds up to 5 minutes, with jitter, and respect Telegram's
`retry_after`. After 6 attempts the notification is `dead_lettered` and an event goes to
the `notifications.dead` topic. Permanent errors (user blocked the bot, chat not found,
bad formatting) are `failed` at once.

### Worker crashes and the duplicate window

1. A worker claims a notification with one conditional `UPDATE` (`queued` to `sending`)
   that also sets a 60-second lease. Only one worker can win, so repeated Kafka messages
   are harmless.
2. It sends, saves the result, then commits the Kafka offset.
3. If it dies, the lease expires and the dispatcher queues the notification again.
4. The attempt number is a fencing token: a slow worker that lost its lease cannot
   overwrite the newer result.

**A duplicate is possible** if Telegram accepts a message and the worker dies, or the
response times out, before the result is saved. Relay cannot tell whether it arrived, so
it sends again. `tests/test_crash_e2e.py` kills a worker at exactly this moment: all 30
messages arrive, and the one in flight arrives twice.

### Push: one notification, many devices

The recipient is the app's own user id. The worker sends to all of that user's devices at
the same time and saves a receipt for each success. If one device fails, the whole
notification is retried, but devices with a receipt are skipped. When a push service says a
device is gone (`404` or `410`), its row is deleted.

- **Duplicates:** the payload carries the notification id, and the demo's service worker
  uses it as the browser's `tag`. A second copy replaces the first instead of showing twice.
- **Privacy:** content is encrypted for each device, so Google, Mozilla or Apple cannot
  read it.
- **SSRF:** clients supply the URL that Relay calls. Only known push services over HTTPS are
  accepted and redirects are not followed, so it cannot be used to reach internal servers.
- **What `sent` means:** the push service accepted it. Web Push gives no proof that the
  device showed it.

The alternative was one row per device. That gives each device its own retry schedule, but
makes one API call produce many statuses. With at most 20 devices per user, receipts are
simpler. Fan-out to thousands of users will need separate rows.

### Known limits

- All tenants share one Telegram bot and one push key.
- A push that reached some devices but ran out of retries for others is `dead_lettered`.

- Order per recipient is best effort: a retried message can arrive after a newer one.
- Each lane in a worker sends one message at a time. Throughput grows by adding workers,
  up to 6 per lane (the partition count).
- There is no proactive rate limiting yet; workers only react to `429`.
- Published outbox rows are not cleaned up yet.
- Email is accepted by the API but fails with `channel_not_configured`.

## 7. Tradeoffs to discuss

| Decision | Alternative | Why this choice |
| --- | --- | --- |
| Redpanda (Kafka API) | Redis Streams, RabbitMQ | Partitions, consumer groups and replay are the concepts interviewers ask about; Redis Streams is the fallback if memory is tight |
| At-least-once plus claims | Exactly-once | Exactly-once is not possible with a provider that has no idempotency key, and Telegram has none. A rare duplicate reminder is better than a lost one |
| Retries and schedules in Postgres | Delay topics in Kafka | Kafka cannot delay a message. One indexed column handles both, and waiting work can be queried |
| `SKIP LOCKED` dispatchers | A leader elected with a Redis lease | Several can run at once, with no failover to get wrong and no extra dependency |
| Outbox | Publish directly from the API | Removes the dual-write failure at the cost of a little latency before sending |
| Raw SQL with asyncpg | An ORM | Every query is visible and easy to explain; the schema is small |
| Web Push first | Firebase with a native app | One open standard covers Android, iPhone and desktop with no app or vendor account. Native apps can be added as another device type |
| SHA-256 key hashes | bcrypt | Keys are high-entropy random values, so a slow hash adds latency without adding security |

## 8. Roadmap

1. Step 1 (done): API, idempotency, outbox, publisher, Telegram worker, retries,
   dead letters, scheduled sends, crash recovery.
2. Push (done): device registration, Web Push delivery, demo app.
3. Step 2: per-tenant credentials, deploy, then a CLI (`relay run -- pytest`) and an MCP server with a `notify` tool.
4. Step 3: per-tenant rate limits, failure webhooks, AlgoAlarm migration.
5. Step 4: metrics, load tests, failure drills, write-up.
