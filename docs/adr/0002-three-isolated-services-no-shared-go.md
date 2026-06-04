# ADR-0002: Three isolated services, no shared Go code

## Status
Accepted

## Date
2026-06-04

## Context
The system is three services — `order-ingest` (producer/API), `order-processor`
(consumer), and `order-query` (read API). A primary goal is to demonstrate real
microservice boundaries: independent build, deploy, and failure domains. The
easiest way to undermine that is a shared "common" Go package that quietly
couples the services together.

## Decision
Each service is its **own Go module** (`order-ingest/`, `order-processor/`,
`order-query/`) with its own `go.mod`, `Dockerfile`, and Docker image. There is
**no shared Go code** between them. The only thing shared is the *contract*:
`contracts/order.proto` (see ADR-0007). Network reach is also isolated in
docker-compose — only the services that need Kafka or Postgres can reach them
(see `SPEC.md` topology table).

## Alternatives Considered

### Single Go module, shared `internal/`
- Pros: simplest layout; zero duplication; one `go build`.
- Cons: blurs service boundaries; trivial to introduce hidden coupling; doesn't
  reflect how independently-deployed services actually work.
- Rejected: defeats the demonstration goal.

### Shared "common" library module
- Pros: DRY for config loading, logging setup, error helpers.
- Cons: couples versioning and release; a change to `common` forces rebuilds and
  re-reasoning across all consumers; the classic distributed-monolith trap.
- Rejected: the small duplication cost is the honest price of independence.

## Consequences
- Some duplication is accepted: generated protobuf code lives in both
  `order-ingest` and `order-processor`; small config/logging boilerplate repeats.
- Each service is independently buildable and deployable; boundaries are real.
- Adding a new service or topic is an "ask first" boundary in `SPEC.md`.
- The contract is shared deliberately and only as a `.proto` file, not as code.
