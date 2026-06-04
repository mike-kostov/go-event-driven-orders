# Spec: go-event-driven-orders

An event-driven microservices demo in Go: an order flows in over HTTP, is
published to Kafka, processed asynchronously through a state machine, and
persisted to Postgres for querying. Built to demonstrate **event-driven
plumbing, clean Go architecture, runnable ops, and CQRS** — and to *prove*
those properties with a load + chaos scenario, not just claim them.

> Status: **DRAFT — Phase 1 (Specify)**. Awaiting human review before Plan.

---

## Assumptions

Decisions already made in discussion are recorded as facts below. These are the
choices I'm **assuming** where we didn't explicitly decide — correct any of them
now or I'll proceed with them:

1. **Go 1.24** (latest stable), one toolchain version across all services.
2. **HTTP:** standard library `net/http` with Go 1.22+ method+pattern routing —
   no web framework (boring, zero deps).
3. **Postgres access:** `sqlc` generates type-safe Go from hand-written SQL,
   over the `jackc/pgx/v5` driver. Generated code is **committed** (like proto).
4. **Migrations:** plain SQL in `db/migrations/`, applied by a one-shot
   `migrate/migrate` (golang-migrate) container in compose.
5. **Protobuf codegen:** `buf` generates Go from `contracts/order.proto`. The
   generated `*.pb.go` is **committed** into each service that needs it, so
   `docker compose up` requires no protoc/buf on the host. `make proto`
   regenerates. (Each service owns its own copy — no shared Go module.)
6. **Kafka:** Apache Kafka in **KRaft mode** (no Zookeeper), single broker.
7. **Postgres 16.**
8. **Testing:** stdlib `testing` (table-driven) for units; `testcontainers-go`
   for integration tests against real Kafka + Postgres.
9. **Config:** environment variables, loaded into a small typed struct per
   service (stdlib only).
10. **Ports:** order-ingest HTTP `:8080`, order-query HTTP `:8081`,
    Postgres `:5432`, Kafka `:9092`.
11. **Lint:** `golangci-lint`.
12. Service names: `order-ingest` / `order-processor` / `order-query` (final).

---

## Objective

**What:** Three independently deployable Go services around Kafka + Postgres,
modelling the lifecycle of a food-delivery **Order**.

**Why:** A portfolio/CV piece that shows the senior parts of event-driven work —
idempotency, dead-lettering, eventual consistency, network isolation — done
deliberately and proven with evidence.

**Users:** Engineers reviewing the repo (and the author, for learning). The
"end user" of the running system is whoever drives the HTTP API / `curl`.

**Success looks like:** `docker compose up` → one command → all services healthy
→ an order can be created, observed transitioning through states, and the
resilience claims (no loss under crash, poison quarantined, safe replay) hold
under the load/chaos scenario.

### The Order lifecycle (state machine)

```
PLACED → CONFIRMED → PREPARING → DISPATCHED → DELIVERED
   └──────────────┴── CANCELLED / FAILED (terminal)
```

Transitions are **client-driven**: a client (or `tools/loadgen`) sends one
command per transition to `order-ingest`, which emits it to Kafka.
`order-processor` validates each command against the order's *persisted* state,
applies legal transitions, and **dead-letters illegal ones** (e.g. DELIVER
before DISPATCH).

### Topology (who talks to what)

```
commands      client ─▶ order-ingest ─produce(key=order_id, 3 partitions)─▶ (orders) ─consume─▶ order-processor ─persist─▶ Postgres
                POST /orders (place);  POST /orders/{id}/{confirm|prepare|dispatch|deliver|cancel}
read          client ─GET /orders[/{id}]──▶ order-query ────────────────────────────────────────────────────────▶ Postgres
dead-letter   order-processor ─illegal transition / poison─▶ (orders.DLT)
replay        client ─POST /admin/replay──▶ order-ingest ─drain (orders.DLT) → republish─▶ (orders)
poison (demo) client ─POST /admin/simulate {count, poison_pct}─▶ order-ingest ─▶ (orders)   (illegal-transition commands)
```

| Service | HTTP | Kafka | Postgres |
|---|---|---|---|
| **order-ingest** | in: `POST /orders` (place), `POST /orders/{id}/{confirm,prepare,dispatch,deliver,cancel}`, `POST /admin/simulate`, `POST /admin/replay` | write `orders` (key=`order_id`, 3 partitions); read `orders.DLT` (replay only) | ❌ |
| **order-processor** | `/healthz`,`/readyz` only | read `orders`; write `orders.DLT` | ✅ read+write |
| **order-query** | in: `GET /orders`, `GET /orders/{id}` | ❌ | ✅ read |

### Key mechanics (decided)

- **Contract:** one `contracts/order.proto` is the single source of truth. It
  models an `OrderCommand` envelope: `event_id`, `order_id`, `type` ∈
  {`PLACE`,`CONFIRM`,`PREPARE`,`DISPATCH`,`DELIVER`,`CANCEL`}, plus items/total
  (for `PLACE`). `order-ingest` and `order-processor` generate their own Go from
  it; `order-query` never touches Kafka, so it has no generated contract code.
- **Commands & transitions:** the lifecycle is command-driven. `order-ingest`
  emits an `OrderCommand` (PLACE on `POST /orders`; the rest on the per-id
  endpoints) **without checking legality** — it has no DB. Transition endpoints
  return `202`; legality is decided asynchronously. `order-processor` validates
  each command against the order's persisted state via the state machine,
  applies legal ones, and dead-letters illegal ones.
- **CQRS in Postgres:** normalized write tables (`orders`, `order_items`,
  `order_events`) are the source of truth; a denormalized read projection
  (`order_view`) is maintained by `order-processor` and read by `order-query`.
  Read/write are eventually consistent.
- **Delivery semantics:** at-least-once. `order-processor` commits Kafka offsets
  **after** the Postgres write succeeds (manual commit).
- **Idempotency:** writes are idempotent via `INSERT ... ON CONFLICT DO NOTHING`
  on the event/business key, so redelivery and replay are safe.
- **Retry:** simple bounded in-process retry with backoff for transient errors;
  on exhaustion or permanent (business-invalid) errors, route to `orders.DLT`
  and commit the offset (so a poison message never blocks its partition).
- **DLQ contents:** original key + value bytes unchanged, plus diagnostic
  headers (`x-error`, `x-attempts`, `x-original-topic/partition/offset`,
  `x-failed-at`).
- **Replay:** operator-triggered. `POST /admin/replay` on `order-ingest` drains
  `orders.DLT` and republishes to `orders`; `order-processor` reprocesses through
  the normal path (idempotency makes this safe).
- **Poison injection (demo):** `POST /orders` validates and rejects bad input
  with `400` (a real API). `POST /admin/simulate {count, poison_pct}` emits a
  burst where `poison_pct`% are **schema-valid but business-invalid** (e.g. an
  illegal transition like DELIVER before DISPATCH) and are pushed to Kafka
  *without* semantic validation, so they reach `order-processor` and exercise
  the DLQ.

---

## Tech Stack

- **Language:** Go 1.24
- **Messaging:** Apache Kafka (KRaft), client `github.com/segmentio/kafka-go`
- **Storage:** PostgreSQL 16; `sqlc`-generated type-safe queries over the
  `github.com/jackc/pgx/v5` driver (committed output)
- **Contract:** Protocol Buffers, codegen via `buf` (committed output)
- **Migrations:** golang-migrate (`migrate/migrate` container)
- **HTTP:** stdlib `net/http`
- **Logging:** stdlib `log/slog` (structured, JSON)
- **Testing:** stdlib `testing` + `github.com/testcontainers/testcontainers-go`
- **Orchestration:** Docker + docker-compose
- **Lint:** golangci-lint

---

## Commands

```
# Lifecycle
make up           # docker compose up --build   (kafka, postgres, migrate, order-ingest, order-processor, order-query)
make down         # docker compose down -v
make logs         # tail compose logs
make ps           # compose ps

# Build / quality (run in each module, or aggregated by the Makefile)
make build        # docker compose build
make test         # go test ./... in each service + tools
make lint         # golangci-lint run in each module
make generate     # buf generate (proto) + sqlc generate (db) → regenerate committed code
make proto        # buf generate only
make sqlc         # sqlc generate only

# Demo / evidence
make seed         # create a few orders via POST /orders
make load ARGS="-rate=200 -duration=30s -concurrency=20"   # tools/loadgen sustained load
make chaos        # inject burst w/ poison via /admin/simulate, kill+restart order-processor
make replay       # POST /admin/replay  → drain orders.DLT back into orders
make lag          # kafka-consumer-groups --describe  (show consumer lag)
```

---

## Project Structure

```
go-event-driven-orders/
├── README.md                 thesis, diagram, curl walkthrough, "production considerations"
├── AGENTS.md                  router + 5 non-negotiables  (already present)
├── SPEC.md                    this file
├── Makefile
├── docker-compose.yml         kafka, postgres, migrate (one-shot), order-ingest, order-processor, order-query
├── .env.example               committed; real .env is gitignored
├── buf.gen.yaml / buf.yaml    proto codegen config
├── sqlc.yaml                  sqlc codegen config
│
├── contracts/
│   └── order.proto            single source of truth for Kafka messages
│
├── db/
│   └── migrations/            *.up.sql / *.down.sql  (applied by migrate container)
│
├── docs/
│   ├── architecture.md        diagram + data flow + topic/table design
│   └── adr/                   ADRs 0001..N (one per real decision)
│
├── order-ingest/              SERVICE 1 — own go.mod, Dockerfile, image
│   ├── main.go
│   ├── internal/{http,produce,genpb}/
│   └── Dockerfile
├── order-processor/           SERVICE 2 — own go.mod, Dockerfile, image
│   ├── main.go
│   ├── internal/{consume,order,store,genpb}/   order/ = state machine
│   └── Dockerfile             store/ = SQL in queries/ + sqlc-generated, committed Go
├── order-query/               SERVICE 3 — own go.mod, Dockerfile, image (NO genpb)
│   ├── main.go
│   ├── internal/{http,store}/  store/ = SQL in queries/ + sqlc-generated, committed Go
│   └── Dockerfile
└── tools/
    └── loadgen/               host tool — own go.mod, NOT a deployed service
        └── main.go

# Vendored verbatim from addyosmani/agent-skills (see ATTRIBUTION.md):
#   skills/  references/  agents/
```

---

## Code Style

Idiomatic Go: small interfaces, explicit error wrapping, `context.Context`
threaded through I/O, structured logging, graceful shutdown. Example — the
order-processor's consume loop sketch:

```go
func (c *Consumer) Run(ctx context.Context) error {
	for {
		msg, err := c.reader.FetchMessage(ctx) // does not commit
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil // graceful shutdown
			}
			return fmt.Errorf("fetch message: %w", err)
		}

		if err := c.handle(ctx, msg); err != nil {
			// permanent/exhausted → dead-letter, then commit to unblock partition
			if derr := c.deadLetter(ctx, msg, err); derr != nil {
				return fmt.Errorf("dead-letter: %w", derr)
			}
			c.log.Warn("message dead-lettered",
				slog.String("reason", err.Error()),
				slog.Int64("offset", msg.Offset))
		}

		// commit AFTER successful handling (or after dead-lettering) — at-least-once
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			return fmt.Errorf("commit: %w", err)
		}
	}
}
```

Conventions: `gofmt`/`golangci-lint` clean; errors wrapped with `%w` and
context; no naked `panic` in request/consume paths; exported symbols documented;
table-driven tests.

---

## Testing Strategy

Roughly a test pyramid (most tests are fast units):

- **Unit (majority):** the order **state machine** (valid/invalid transitions),
  validation, DLQ-routing decisions. Pure functions, table-driven, no I/O.
- **Integration (few, high-value):** `testcontainers-go` spins real Kafka +
  Postgres to verify: produce→consume→persist, **idempotency** (same event twice
  → one row), **at-least-once across a crash**, and **dead-letter + replay**.
- **Manual / evidence:** the `make chaos` scenario is the end-to-end proof
  (see Success Criteria). Not a unit test, but a documented, repeatable check.

Tests live beside code (`_test.go`). No coverage-percentage gate; coverage is
meaningful tests on the state machine and the consumer's correctness paths.

---

## Boundaries

**Always:**
- Write the failing test first for domain logic (state machine, validation).
- `make test` and `make lint` green before any commit.
- Commit the offset only *after* the DB write (or dead-letter) succeeds.
- Make consumer writes idempotent (`ON CONFLICT`).
- Keep `SPEC.md` and ADRs updated when a decision changes (spec is living).
- Conventional-commit messages; small, reviewable commits.

**Ask first:**
- Adding a Go dependency, a new service, or a new Kafka topic.
- Changing `contracts/order.proto` (it's the cross-service contract).
- Database schema / migration changes.
- Changing ports or the network-isolation rules in the topology table.
- Adding infrastructure (metrics stack, registry, proxy, etc.).

**Never:**
- Commit secrets or a real `.env`.
- Share Go code between the three services (contract is shared via `.proto` only).
- Give `order-query` Kafka access, or give `order-ingest` Postgres access (violates isolation).
- Add a `Co-Authored-By` / "Generated with Claude Code" trailer to commits.
- Remove or skip a failing test to make CI pass.
- Pull in Vault, Caddy, dynamic DNS, gRPC, Kubernetes, or a frontend — all
  explicitly out of scope (documented in README "Production considerations").

---

## Success Criteria

Specific, testable conditions for "done":

1. **One-command boot:** `make up` brings up kafka, postgres, migrate,
   order-ingest, order-processor, order-query; all report healthy via compose
   healthchecks.
2. **Happy path:** `POST /orders` returns `202` with an order id; issuing the
   transition commands (`confirm`→`prepare`→`dispatch`→`deliver`) drives it
   through `PLACED → … → DELIVERED`, observable via `GET /orders/{id}`.
   `make seed` performs this sequence.
3. **Validation:** malformed `POST /orders` returns `400` and produces nothing
   to Kafka.
4. **Idempotency:** the same event delivered twice results in exactly one row
   (verified by an integration test).
5. **No loss under crash:** during a `make load` run, `kill -9` the
   order-processor and restart it; afterwards `processed_count + dlq_count == produced_count`
   (zero lost orders), and consumer lag returns to ~0.
6. **Poison quarantine:** `make chaos` with `poison_pct=10` results in ~10% of
   messages in `orders.DLT` (all business-invalid) and the rest processed; no
   good order is dead-lettered; the partition never stalls.
7. **Safe replay:** `make replay` drains `orders.DLT` into `orders`; previously
   failed-but-now-valid messages process; already-processed ones are no-ops.
8. **Quality gates:** `make test` and `make lint` pass.
9. **Docs:** README explains the thesis with the diagram and a copy-pasteable
   `curl` walkthrough; ADRs record the major decisions; AI assistance is
   disclosed openly.

---

## Open Questions

1. ~~Commit generated proto, or generate at Docker build?~~ **Resolved: commit
   generated code** (both proto and sqlc).
2. **`query` read API shape:** assumed `GET /orders?status=&limit=&offset=`
   (offset pagination + optional status filter). — *Proceeding with this unless
   you'd prefer cursor pagination.*
3. ~~Record ADRs before or alongside implementation?~~ **Resolved: write ADRs
   right after spec approval, before code.**
4. ~~Final service names?~~ **Resolved: `order-ingest` / `order-processor` /
   `order-query`.**
