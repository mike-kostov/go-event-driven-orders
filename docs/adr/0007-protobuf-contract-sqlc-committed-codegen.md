# ADR-0007: Protobuf contract without a schema registry; sqlc; committed codegen

## Status
Accepted

## Date
2026-06-04

## Context
The three services share no Go code (ADR-0002), yet `order-ingest` and
`order-processor` must agree on the Kafka message format, and the DB-touching
services need typed access to Postgres. We also want the repo to clone and run
with `docker compose up` and **no extra toolchain** on the host. Two contracts
are in play: the Kafka message schema and the SQL query types.

## Decision
- **Message contract:** a single `contracts/order.proto` is the source of truth.
  `buf` generates Go from it **independently per service** that speaks Kafka
  (`order-ingest`, `order-processor`). `order-query` never touches Kafka, so it
  has no generated contract code. No schema registry.
- **DB access:** `sqlc` generates type-safe Go from hand-written SQL for the
  DB-touching services (`order-processor`, `order-query`), over the `pgx/v5`
  driver.
- **Generated code is committed.** `docker compose up` needs no `buf`, `protoc`,
  or `sqlc` on the host. `make generate` regenerates after a `.proto` or SQL
  change.

## Alternatives Considered

### Confluent Schema Registry + Avro
- Pros: the "full" cross-service contract pattern; registry-enforced compatibility.
- Cons: pulls toward the confluent client (rejected in ADR-0003) and adds a
  registry container.
- Rejected: heavier than this demo warrants; a committed `.proto` is enough.

### Plain JSON, each service defines its own struct copy
- Pros: simplest; no codegen.
- Cons: no typed contract; structs silently drift between services.
- Rejected: drift risk is exactly what a contract should prevent.

### Generate code at Docker build instead of committing it
- Pros: cleaner tree; only the `.proto`/SQL in git.
- Cons: the build then needs `buf`/`sqlc` in the image; slower clone-and-run.
- Rejected: committing generated code optimizes for the reviewer who clones.

### Raw pgx or an ORM (GORM) instead of sqlc
- Pros (pgx): no codegen. Pros (GORM): less SQL.
- Cons: raw pgx is more boilerplate and untyped scanning; GORM hides SQL behind
  magic and is heavier.
- Rejected: `sqlc` gives type safety while keeping hand-written SQL visible.

## Consequences
- A typed contract with **zero shared Go runtime code** between services.
- Cloners build and run with no extra tools installed.
- Cost: generated code is duplicated per service and must be regenerated
  (`make generate`) when `contracts/order.proto` or the SQL changes.
- Changing `contracts/order.proto` is an "ask first" boundary in `SPEC.md`.
- `buf.yaml`/`buf.gen.yaml` and `sqlc.yaml` configure the generators.
