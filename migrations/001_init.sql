CREATE TABLE IF NOT EXISTS events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    available_seats INT NOT NULL CHECK (available_seats >= 0),
    price_cents BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS reservations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id UUID NOT NULL REFERENCES events(id),
    user_id TEXT NOT NULL,
    user_email TEXT NOT NULL,
    seats INT NOT NULL CHECK (seats > 0),
    status TEXT NOT NULL CHECK (status IN ('HELD', 'PAID', 'EXPIRED')),
    idempotency_key TEXT NOT NULL UNIQUE,
    encrypted_ticket_code TEXT,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'PUBLISHED')),
    retry_count INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS processed_webhooks (
    webhook_id TEXT PRIMARY KEY,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_outbox_events_pending
    ON outbox_events (created_at)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_reservations_held_expires
    ON reservations (expires_at)
    WHERE status = 'HELD';

INSERT INTO events (id, name, available_seats, price_cents)
VALUES (
    '11111111-1111-1111-1111-111111111111',
    'TicketHold Launch Night',
    5,
    4900
)
ON CONFLICT (id) DO NOTHING;
