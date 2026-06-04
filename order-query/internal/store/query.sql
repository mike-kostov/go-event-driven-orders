-- name: GetOrderView :one
SELECT order_id, state, customer, total_cents, items, last_event_id, created_at, updated_at
FROM order_view
WHERE order_id = $1;

-- name: ListOrderViews :many
-- Optional status filter + offset pagination (GET /orders?status=&limit=&offset=).
SELECT order_id, state, customer, total_cents, items, last_event_id, created_at, updated_at
FROM order_view
WHERE (sqlc.narg('state')::text IS NULL OR state = sqlc.narg('state'))
ORDER BY created_at DESC
LIMIT $1 OFFSET $2;
