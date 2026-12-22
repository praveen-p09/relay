ALTER TYPE channel ADD VALUE 'push';

-- A user's browsers and phones. For push, notifications.recipient is the app's own user id.
CREATE TABLE devices (
    id          uuid PRIMARY KEY,
    tenant_id   uuid NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    user_id     text NOT NULL,
    endpoint    text NOT NULL,
    p256dh      bytea NOT NULL,  -- The device's public key: only the device can decrypt.
    auth        bytea NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT devices_endpoint_uq UNIQUE (tenant_id, endpoint)
);
CREATE INDEX devices_user_idx ON devices (tenant_id, user_id, created_at DESC);

-- Which devices already got a notification, so a retry only goes to the others.
-- device_id has no foreign key: the receipt must survive the device being removed.
CREATE TABLE push_receipts (
    notification_id  uuid NOT NULL REFERENCES notifications (id) ON DELETE CASCADE,
    device_id        uuid NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (notification_id, device_id)
);
