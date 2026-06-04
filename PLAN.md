# Plan: go-event-driven-orders

Phase 2 (Plan) of spec-driven development. Derived from `SPEC.md` and the ADRs.
Strategy: build the **foundation**, then a **thin happy-path slice end-to-end**,
then layer **resilience** (the thesis), then **polish + docs**. Each step has a
concrete verification checkpoint; we don't advance until it's green.

> Status: **DRAFT — awaiting review before Phase 3 (Tasks) / implementation.**

---

## Components & dependencies

```
contracts/order.proto ──buf──▶ genpb (order-ingest, order-processor)
db/migrations + sqlc  ──────▶ store code (order-processor write, order-query read)

order-processor  = order/ (state machine, pure)  + store (sqlc)  + consume (kafka-go reader,
                   manual commit, retry, DLQ producer)  + http (health)  + main (wiring, shutdown)
order-ingest     = produce (kafka writer)  + http (POST /orders, /admin/simulate, /admin/replay)
                   + main
order-query      = store (sqlc read)  + http (GET /orders, /orders/{id})  + main
tools/loadgen    = HTTP load/chaos driver (host tool)

infra            = docker-compose (kafka KRaft, postgres, migrate one-shot, topic init, 3 services)
glue             = Makefile, .env.example, buf.yaml/buf.gen.yaml, sqlc.yaml, golangci config
docs             = README, docs/architecture.md  (+ ADRs, already done)
```

Dependency direction: **contracts + schema** underpin everything; the
**state machine** is pure and has no deps; `order-processor` is the critical
path; `order-ingest` and `order-query` can be built in either order once the
foundation exists.

---

## Build order (vertical slices)

### Phase A — Foundation
| # | Work | Verify |
|---|------|--------|
| A1 | docker-compose with **kafka (KRaft, single broker) + postgres** only; `.env.example`; Makefile `up`/`down`/`ps`/`logs`; healthchecks | `make up` → both containers report healthy |
| A2 | `contracts/order.proto` — `OrderCommand` envelope (`event_id`, `order_id`, `type` ∈ {PLACE,CONFIRM,PREPARE,DISPATCH,DELIVER,CANCEL}, items, total); `buf.yaml`/`buf.gen.yaml`; generate committed `genpb` into ingest + processor | `make proto` regenerates; `buf lint` clean; both modules compile |
| A3 | `db/migrations` (`orders`, `order_items`, `order_events`, `order_view`; unique keys for idempotency); `sqlc.yaml`; SQL queries; generate committed store code | `migrate up`/`down` clean against pg; `make sqlc` compiles |
| A4 | Topic provisioning: `orders` (**3 partitions**, keyed by `order_id`) + `orders.DLT` (1 partition) — init step in compose | topics exist after `make up` with correct partition counts |

### Phase B — Happy-path slice (prove the pipe)
| # | Work | Verify |
|---|------|--------|
| B1 | `order-processor` **state machine** in `order/` — `(currentState, command) → targetState \| error`; legal vs illegal transitions. **TDD: failing tests first.** | `go test ./...` unit tests pass (table-driven) |
| B2 | `order-processor` consume + store: kafka-go reader (no auto-commit), apply transition, write via sqlc `ON CONFLICT`, commit **after** write; health; main + graceful shutdown | integration test (testcontainers): produce→consume→row; **idempotency** test (same event twice → one row) |
| B3 | `order-ingest`: `POST /orders` (place; validate payload + produce) and `POST /orders/{id}/{confirm,prepare,dispatch,deliver,cancel}` (emit command, **no legality check**) — all keyed by `order_id`; health; main | integration test: valid place → message on `orders`; malformed place → `400`, nothing produced; transition endpoint → `202` + command emitted |
| B4 | `order-query`: sqlc read queries + `GET /orders?status=&limit=&offset=`, `GET /orders/{id}`; health; main | integration test: seeded row → GET returns it |
| B5 | Wire all into docker-compose (migrate one-shot via `service_completed_successfully`, 3 services, healthchecks, `depends_on`); Makefile `seed` (place → confirm → prepare → dispatch → deliver) | `make up && make seed` → `curl GET /orders/{id}` shows `PLACED→…→DELIVERED` (**Success Criteria 1–3**) |

### Phase C — Resilience (the thesis)
| # | Work | Verify |
|---|------|--------|
| C1 | `order-processor` retry + DLQ: bounded in-process retry (transient); on permanent/exhausted → publish to `orders.DLT` w/ headers, commit offset | integration test: poison → lands in `orders.DLT`, partition keeps progressing |
| C2 | `order-ingest` `/admin/simulate {count, poison_pct}` (burst; `poison_pct`% are illegal-transition commands that bypass validation) + `/admin/replay` (drain DLT → republish) | integration test: replay reprocesses; already-done = no-op (**Success Criteria 4**) |
| C3 | `tools/loadgen` (rate/concurrency/duration + client summary); Makefile `load`/`chaos`/`lag` | `make chaos`: `processed+dlq==sent`, no loss, lag→0; poison all in DLT; `make replay` clean (**Success Criteria 5–7**) |

### Phase D — Polish & docs
| # | Work | Verify |
|---|------|--------|
| D1 | `README` (thesis, diagram, `curl` walkthrough, "Production considerations": Vault/Caddy/retry-topics/Schema-Registry/k8s); `docs/architecture.md` | README runs as written from a clean clone |
| D2 | `golangci-lint` config per module; `make lint`; final `make test` | `make lint` + `make test` green (**Success Criteria 8–9**) |

---

## Parallel vs sequential
- **Sequential:** A (foundation) → B → C → D. Resilience needs the happy path; the
  happy path needs contracts + schema.
- **Flexible order within a phase:** A2/A3 are independent; B3 and B4 are
  independent once A is done (B2 is the critical path); the README (D1) can be
  drafted incrementally alongside B–C and finalized in D.
- Single implementer, so "parallel" means "no dependency — order can flex," not
  concurrent work.

---

## Risks & mitigations
| Risk | Mitigation |
|------|------------|
| Kafka KRaft single-broker startup/health flakiness in compose | Real healthcheck (broker API/`kafka-topics`), `depends_on: service_healthy`, restart/retry; topic init waits for healthy broker |
| Topic auto-create vs explicit | Explicit creation in A4 (controls partition count for per-key ordering); don't rely on auto-create |
| testcontainers integration tests slow/heavy | Keep them few + high-value; gate behind `-short` skip so unit runs stay fast |
| Offset-commit-after-write correctness (subtle) | Dedicated crash/redelivery integration test (B2, C); ADR-0005 is the spec |
| Per-key ordering | Producer sets message key = `order_id` (B3); single partition or keyed partitioning |
| Committed generated code drifting from sources | `make generate` is the single regen path; documented; (optional CI drift-check later — out of scope now) |
| Apple Silicon (arm64) image availability | Use multi-arch images (apache/kafka, postgres:16, migrate/migrate) |
| sqlc + pgx/v5 config correctness | Validate generation early in A3 before building on it |

---

## Verification checkpoints (summary)
Every slice above ends in a green check. The `SPEC.md` Success Criteria map to:
**B5 → 1–3**, **C2 → 4**, **C3 → 5–7**, **D2 → 8–9**. Implementation will proceed
under `incremental-implementation` + `test-driven-development` (state machine and
correctness paths get failing tests first).

---

## Resolved plan-level questions
1. **Partitions for `orders`:** **3**, keyed by `order_id` (per-key ordering;
   meaningful partition/lag demo). `orders.DLT` = 1 partition.
2. **Lifecycle driver:** **client-driven transitions** — each transition is a
   command the client/`loadgen` sends to `order-ingest`; `order-processor`
   validates it against persisted state and dead-letters illegal commands. This
   is also what makes the DLQ poison realistic (an illegal transition).
