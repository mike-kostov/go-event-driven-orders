-- Write model (source of truth) -------------------------------------------

-- Current state of each order.
CREATE TABLE orders (
    order_id    TEXT PRIMARY KEY,
    state       TEXT        NOT NULL,
    customer    TEXT        NOT NULL DEFAULT '',
    total_cents BIGINT      NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Line items, written once on PLACE.
CREATE TABLE order_items (
    id               BIGSERIAL PRIMARY KEY,
    order_id         TEXT    NOT NULL REFERENCES orders (order_id) ON DELETE CASCADE,
    sku              TEXT    NOT NULL,
    name             TEXT    NOT NULL,
    quantity         INTEGER NOT NULL,
    unit_price_cents BIGINT  NOT NULL
);
CREATE INDEX order_items_order_id_idx ON order_items (order_id);

-- Append-only event log AND idempotency anchor: event_id is the primary key,
-- so re-applying the same command (redelivery or replay) is a no-op via
-- INSERT ... ON CONFLICT DO NOTHING (ADR-0005, ADR-0006).
CREATE TABLE order_events (
    event_id   TEXT PRIMARY KEY,
    order_id   TEXT        NOT NULL,
    type       TEXT        NOT NULL,
    from_state TEXT,
    to_state   TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX order_events_order_id_idx ON order_events (order_id);

-- Read projection (CQRS) ---------------------------------------------------

-- Denormalized read model maintained by order-processor and served by
-- order-query. Items are embedded as JSONB so the query API reads one table.
CREATE TABLE order_view (
    order_id      TEXT PRIMARY KEY,
    state         TEXT        NOT NULL,
    customer      TEXT        NOT NULL DEFAULT '',
    total_cents   BIGINT      NOT NULL DEFAULT 0,
    items         JSONB       NOT NULL DEFAULT '[]'::jsonb,
    last_event_id TEXT        NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX order_view_state_idx ON order_view (state);
