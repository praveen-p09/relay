-- Delivery state. Postgres is the source of truth; a Kafka message only says "look at this id".
ALTER TABLE notifications
    ADD COLUMN parse_mode           text CHECK (parse_mode IN ('MarkdownV2', 'HTML')),
    ADD COLUMN attempts             int NOT NULL DEFAULT 0,
    -- Set while a notification waits (scheduled send or retry). NULL means it is already
    -- in the outbox or the queue.
    ADD COLUMN next_attempt_at      timestamptz,
    -- Set while a worker owns the notification. If it passes, the worker is presumed dead.
    ADD COLUMN lease_until          timestamptz,
    ADD COLUMN error_code           text,
    ADD COLUMN provider_message_id  text,
    ADD COLUMN sent_at              timestamptz;

-- Partial indexes: the dispatcher only looks at waiting and in-flight rows.
CREATE INDEX notifications_due_idx ON notifications (next_attempt_at)
    WHERE status = 'queued' AND next_attempt_at IS NOT NULL;
CREATE INDEX notifications_lease_idx ON notifications (lease_until) WHERE status = 'sending';

-- One row per finished attempt, for debugging and delivery metrics.
CREATE TABLE delivery_attempts (
    notification_id  uuid NOT NULL REFERENCES notifications (id) ON DELETE CASCADE,
    attempt          int NOT NULL,
    outcome          text NOT NULL,
    error_code       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (notification_id, attempt)
);

-- Before this migration, future sends went straight to the outbox. Nothing published them
-- yet, so move them back to waiting.
WITH moved AS (
    UPDATE notifications SET next_attempt_at = send_at
    WHERE status = 'queued' AND send_at > now()
    RETURNING id
)
DELETE FROM outbox USING moved
WHERE published_at IS NULL AND payload->>'notification_id' = moved.id::text;
