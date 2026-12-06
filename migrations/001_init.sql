-- Tenants are the apps that call Relay (for example, AlgoAlarm).
CREATE TABLE tenants (
    id          uuid PRIMARY KEY,
    name        text NOT NULL UNIQUE,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- API keys are stored as SHA-256 hashes. The prefix identifies a key without revealing it.
CREATE TABLE api_keys (
    id          uuid PRIMARY KEY,
    tenant_id   uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    key_prefix  text NOT NULL,
    key_hash    bytea NOT NULL UNIQUE,
    created_at  timestamptz NOT NULL DEFAULT now(),
    revoked_at  timestamptz
);
CREATE INDEX api_keys_tenant_idx ON api_keys (tenant_id);

CREATE TYPE channel AS ENUM ('email', 'telegram');
CREATE TYPE priority AS ENUM ('critical', 'normal', 'bulk');
CREATE TYPE notification_status AS ENUM ('queued', 'sending', 'sent', 'failed', 'dead_lettered');

CREATE TABLE notifications (
    id               uuid PRIMARY KEY,
    tenant_id        uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    idempotency_key  text NOT NULL,
    request_hash     bytea NOT NULL,
    channel          channel NOT NULL,
    recipient        text NOT NULL,
    subject          text,
    body             text NOT NULL,
    priority         priority NOT NULL DEFAULT 'normal',
    send_at          timestamptz NOT NULL,
    status           notification_status NOT NULL DEFAULT 'queued',
    metadata         jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    -- The database, not application code, guarantees one notification per key.
    CONSTRAINT notifications_idempotency_uq UNIQUE (tenant_id, idempotency_key)
);
CREATE INDEX notifications_tenant_created_idx ON notifications (tenant_id, created_at DESC);

-- Transactional outbox: written in the same transaction as the notification, then
-- published to Redpanda by a separate process. See docs/design.md section 6.
CREATE TABLE outbox (
    id            bigserial PRIMARY KEY,
    topic         text NOT NULL,
    msg_key       text NOT NULL,
    payload       jsonb NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);
-- Partial index: the publisher only ever scans unpublished rows, so keep that index tiny.
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
