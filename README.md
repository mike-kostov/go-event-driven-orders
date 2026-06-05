# go-event-driven-orders

An event-driven microservices demo in Go. An order flows in over HTTP, is
published to Kafka, processed asynchronously through a state machine, and
persisted to PostgreSQL for querying. It's built to demonstrate the parts of
event-driven work that actually matter — **idempotency, dead-lettering, eventual
consistency, and network isolation** — and to *prove* them with a load + chaos
test rather than just claim them.

Three independently deployable services, one Kafka topic (+ a dead-letter topic),
one Postgres, and a single `docker compose up`.

```
commands     client ─▶ order-ingest ─produce(key=order_id, 3 partitions)─▶ (orders) ─consume─▶ order-processor ─persist─▶ Postgres
               POST /orders (place);  POST /orders/{id}/{confirm|prepare|dispatch|deliver|cancel}
read          client ─GET /orders[/{id}]──▶ order-query ────────────────────────────────────────────────────────▶ Postgres
dead-letter   order-processor ─illegal transition / poison─▶ (orders.DLT)
replay        client ─POST /admin/replay──▶ order-ingest ─drain (orders.DLT) → republish─▶ (orders)
```

| Service | Role | HTTP | Kafka | Postgres |
|---|---|---|---|---|
| **order-ingest** | producer / write API | `:8080` | write `orders`, read `orders.DLT` (replay) | — |
| **order-processor** | consumer / state machine | health only | read `orders`, write `orders.DLT` | read + write |
| **order-query** | read API | `:8081` | — | read |

The network reach is deliberately segmented: only `order-query`/`order-processor`
touch Postgres, only `order-ingest`/`order-processor` touch Kafka.

## Quick start

```bash
make up      # build + start kafka, postgres, migrations, and the 3 services (waits for healthy)
make seed    # place an order and walk it PLACED -> CONFIRMED -> ... -> DELIVERED
make down    # stop everything and wipe volumes
```

Requirements: Docker. (Go, `buf`, `sqlc`, and `migrate` are only needed to
*regenerate* code or run tests — generated code is committed.)

### Walk an order through its lifecycle by hand

```bash
# place
curl -s -XPOST localhost:8080/orders -H 'content-type: application/json' \
  -d '{"customer":"alice","items":[{"sku":"PIZZA","name":"Margherita","quantity":1,"unit_price_cents":1500}]}'
# => {"order_id":"<id>"}

# drive transitions (async; legality is validated by order-processor)
curl -s -XPOST localhost:8080/orders/<id>/confirm
curl -s -XPOST localhost:8080/orders/<id>/prepare
curl -s -XPOST localhost:8080/orders/<id>/dispatch
curl -s -XPOST localhost:8080/orders/<id>/deliver

# read the projection
curl -s localhost:8081/orders/<id>
curl -s "localhost:8081/orders?status=DELIVERED&limit=20"
```

The lifecycle is **client-driven**: each transition is a command the client sends
to `order-ingest`, which emits it to Kafka. `order-processor` validates each
command against the order's persisted state and **dead-letters illegal ones**
(e.g. `DELIVER` before `DISPATCH`).

## The resilience demo

This is the point of the project. Each claim is backed by a command.

```bash
# sustained load (client-side throughput summary)
make load ARGS="-rate=200 -duration=30s -concurrency=20 -poison-pct=10"

# chaos: inject a poison burst, kill -9 the processor mid-flight, restart it,
#        then assert no orders were lost or duplicated and all poison was
#        quarantined in orders.DLT, with consumer lag back to 0.
make chaos

# inspect consumer-group lag
make lag

# drain the dead-letter topic back into orders (operator-triggered, bounded)
curl -s -XPOST localhost:8080/admin/replay
```

What holds under `make chaos` (a `kill -9` mid-stream):

- **No loss, no duplicates.** Offsets are committed only *after* the DB write
  (at-least-once), and writes are idempotent (`INSERT … ON CONFLICT` keyed on the
  event id), so redelivered in-flight messages reprocess as no-ops.
- **Poison is quarantined, not retried forever.** Permanent failures go to
  `orders.DLT` with diagnostic headers and the offset is committed, so a poison
  message never blocks its partition (head-of-line blocking).
- **Replay is safe and bounded.** `/admin/replay` re-emits dead-letters to
  `orders`; idempotency makes reprocessing a no-op for already-applied messages,
  and a high-watermark snapshot stops the replay from chasing its own tail.

## Commands

| Command | What it does |
|---|---|
| `make up` / `make down` | start (build, wait for healthy) / stop + wipe |
| `make ps` / `make logs` | compose status / tail logs |
| `make seed` | place an order and drive it to DELIVERED |
| `make load ARGS="…"` | sustained HTTP load via `tools/loadgen` |
| `make chaos` | kill-9 chaos test proving no loss |
| `make lag` | order-processor consumer-group lag |
| `make migrate` | apply DB migrations (one-shot) |
| `make generate` | regenerate committed code (`buf` + `sqlc`) |
| `make test` / `make lint` | tests / linter across all modules |

## Layout

```
contracts/order.proto      single source of truth for the Kafka message (OrderCommand)
db/migrations/             SQL schema (write model + order_view read projection)
order-ingest/              SERVICE — HTTP -> Kafka (own go.mod, Dockerfile, image)
order-processor/           SERVICE — Kafka -> state machine -> Postgres
order-query/               SERVICE — Postgres -> HTTP (read-only)
tools/loadgen/             dev tool — load generator (not deployed)
docs/architecture.md       data flow, topics, schema
docs/adr/                  Architecture Decision Records (the "why")
```

Each service is its own Go module and shares **no Go code** with the others — the
only shared artifact is `contracts/order.proto`. See
[`docs/adr/0002`](docs/adr/0002-three-isolated-services-no-shared-go.md).

## Design decisions

The reasoning behind the major choices lives in [`docs/adr/`](docs/adr):
isolated services, `segmentio/kafka-go` over confluent, CQRS in Postgres only,
at-least-once + idempotency, the DLQ + operator replay, protobuf without a schema
registry (+ `sqlc`), and client-driven transitions.

## Testing

- **Unit** (fast, no infra): the order state machine, command mapping, and the
  consumer's retry/dead-letter routing.
- **Integration** (`testcontainers-go`, skipped with `-short`): persist +
  idempotency against real Postgres; read API against real Postgres.
- **End-to-end evidence**: `make seed` (happy path) and `make chaos` (no-loss
  under failure).

```bash
make test                 # all modules
go test -short ./...      # (inside a module) unit tests only
```

## Production considerations (deliberately out of scope)

This repo is scoped to the event-driven core. In a real deployment you'd add,
and they were left out on purpose to keep the focus:

- **Secrets** via Vault / SOPS / a cloud secret manager (here: `.env`).
- **Ingress / TLS** via an API gateway (Caddy, Traefik, nginx) — services are
  plain HTTP on localhost here.
- **Schema Registry** (Confluent + Avro/Protobuf) for contract evolution — here
  the `.proto` is shared as a file and codegen is committed.
- **Non-blocking retry topics** (tiered `retry.5s`, `retry.1m`, …) instead of the
  simple bounded in-process retry.
- **Observability stack** (Prometheus/Grafana, OpenTelemetry tracing) beyond
  structured logs and health checks.
- **AuthN/Z**, rate limiting, and multi-broker Kafka with real replication.
- **Kubernetes** manifests — compose is the right altitude for a demo.

## A note on how this was built

Built with [Claude Code](https://claude.com/claude-code) as a pair engineer. The
architecture decisions, scoping, and review are mine and are documented in
[`docs/adr/`](docs/adr) and [`SPEC.md`](SPEC.md); the engineering workflow
followed the skills vendored under `skills/` (see
[`ATTRIBUTION.md`](ATTRIBUTION.md)).
