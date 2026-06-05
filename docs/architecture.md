# Architecture

How `go-event-driven-orders` fits together. For the *why* behind each choice,
see the ADRs in [`docs/adr/`](adr).

## Data flow

```
                POST /orders                         consume (group: order-processor)
  client ─────▶ order-ingest ──produce──▶  ( orders )  ─────────────▶  order-processor
  POST /orders/{id}/{transition}          3 partitions                   │
                  │  key = order_id                                      │ validate transition
                  │                                                      │ (state machine)
                  │                                          ┌───────────┴───────────┐
                  │                                          │                       │
                  │                                     legal? apply            illegal/poison
                  │                                          │                       │
                  ▼ POST /admin/replay                       ▼                       ▼
            (drain orders.DLT)                          Postgres                ( orders.DLT )
                  │  republish                      write model + order_view      1 partition
                  └────────────▶ ( orders )                  ▲
                                                             │ read
  client ── GET /orders[/{id}] ──────────────────────▶ order-query
```

- **Write path:** `order-ingest` validates the request shape, builds an
  `OrderCommand`, and produces it to `orders` keyed by `order_id` (so all
  commands for one order share a partition and are processed in order).
- **Processing:** `order-processor` consumes, looks up the order's current state,
  runs the state machine, and — in one transaction — appends to the event log,
  updates the write model, and updates the read projection.
- **Read path:** `order-query` serves the denormalized `order_view` projection.
- **Failure path:** permanent failures (illegal transition, malformed payload) or
  exhausted transient retries are dead-lettered to `orders.DLT`.

## The order lifecycle

```
PLACED → CONFIRMED → PREPARING → DISPATCHED → DELIVERED
   └──────────────┴── CANCELLED        (CANCEL allowed only before DISPATCH)
```

Transitions are **client-driven** (ADR-0008): each is a command sent to
`order-ingest`. `order-ingest` does not check legality (it has no DB);
`order-processor` validates against persisted state and dead-letters illegal
commands. The state machine is pure domain logic in `order-processor/internal/order`.

## Topics

| Topic | Partitions | Key | Producers | Consumers |
|---|---|---|---|---|
| `orders` | 3 | `order_id` | `order-ingest`; `order-ingest` (replay) | `order-processor` (group `order-processor`) |
| `orders.DLT` | 1 | original | `order-processor` | `order-ingest` (group `order-ingest-replay`, replay only) |

Topic auto-creation is disabled; a one-shot `topic-init` container creates them
with explicit partition counts.

## The message contract

A single `contracts/order.proto` defines `OrderCommand`:

- `event_id` — unique; the idempotency key.
- `order_id` — partition key.
- `type` — `PLACE | CONFIRM | PREPARE | DISPATCH | DELIVER | CANCEL`.
- `issued_at`, and (for `PLACE`) `items`, `total_cents`, `customer`.

`order-ingest` and `order-processor` each generate their own Go from it via
`buf` (committed). `order-query` never touches Kafka, so it has no contract code.
See ADR-0007.

## Storage (CQRS in Postgres, ADR-0004)

Write model (source of truth):

- `orders` — current state per order.
- `order_items` — line items, written on `PLACE`.
- `order_events` — append-only log; `event_id` is the **primary key**, making it
  the idempotency anchor (`INSERT … ON CONFLICT DO NOTHING`).

Read model:

- `order_view` — denormalized projection (items embedded as JSONB), maintained by
  `order-processor` and served by `order-query`. Eventually consistent with the
  write model.

Schema lives in `db/migrations/`, applied by a one-shot `migrate` container and
read by `sqlc` to generate type-safe queries.

## Delivery semantics (ADR-0005)

At-least-once. `order-processor` commits Kafka offsets **only after** the DB write
(or dead-letter) succeeds, and all writes are idempotent on `event_id`. The
combination yields effectively-once *effects* on the database — redelivery after a
crash, and replay, are both safe.

## Failure handling & replay (ADR-0006)

- Transient errors → bounded in-process retry (3×) with backoff.
- Permanent errors or exhausted retries → publish to `orders.DLT` with headers
  (`x-error`, `x-attempts`, `x-original-topic/partition/offset`, `x-failed-at`),
  then commit the offset so the partition keeps moving.
- Replay (`POST /admin/replay`) drains `orders.DLT` back into `orders`, bounded by
  a high-watermark snapshot so it doesn't chase messages re-dead-lettered during
  the same run. It's operator-triggered — run it after fixing the root cause.

## Runtime topology

`docker-compose.yml` wires: `kafka` (KRaft, single node) and `postgres` (both
health-gated), the one-shot `topic-init` and `migrate`, then the three services,
each gated on its dependencies (`depends_on` with `service_healthy` /
`service_completed_successfully`) and health-checked via `/healthz`.
