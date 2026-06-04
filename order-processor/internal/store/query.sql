-- name: InsertEvent :one
-- Idempotency anchor (ADR-0005): returns a row only when newly inserted.
-- On conflict (already processed), returns no row so the caller can skip.
INSERT INTO order_events (event_id, order_id, type, from_state, to_state)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id;

-- name: GetOrderState :one
SELECT state FROM orders WHERE order_id = $1;

-- name: InsertOrder :exec
INSERT INTO orders (order_id, state, customer, total_cents)
VALUES ($1, $2, $3, $4)
ON CONFLICT (order_id) DO NOTHING;

-- name: InsertOrderItem :exec
INSERT INTO order_items (order_id, sku, name, quantity, unit_price_cents)
VALUES ($1, $2, $3, $4, $5);

-- name: UpdateOrderState :exec
UPDATE orders SET state = $2, updated_at = now() WHERE order_id = $1;

-- name: InsertOrderView :exec
-- Read-projection row created on PLACE.
INSERT INTO order_view (order_id, state, customer, total_cents, items, last_event_id)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (order_id) DO NOTHING;

-- name: UpdateOrderViewState :exec
UPDATE order_view
SET state = $2, last_event_id = $3, updated_at = now()
WHERE order_id = $1;
