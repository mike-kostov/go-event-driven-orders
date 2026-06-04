# ADR-0004: CQRS with Postgres only

## Status
Accepted

## Date
2026-06-04

## Context
The system needs to persist orders for both writing (the processor applying state
transitions) and reading (the query API serving lookups). We want to demonstrate
CQRS — a separation of the write model from the read model — without
over-engineering the storage layer for access patterns that don't justify it.
The read API's job is lookup by id and filter/paginate by status, not full-text
or faceted search.

## Decision
Use **PostgreSQL only**, with CQRS expressed *inside* Postgres:

- **Write model (source of truth):** normalized tables — `orders`,
  `order_items`, `order_events` — written by `order-processor`.
- **Read model:** a denormalized projection `order_view`, maintained by
  `order-processor` from the event flow and read by `order-query`.

The read and write models are **eventually consistent**. `order-query` is
read-only; it never writes.

## Alternatives Considered

### Elasticsearch as the read store
- Pros: ideal for full-text and faceted search over piles of events.
- Cons: our reads are id/status lookups — ES would be the wrong tool, and using
  it here would read as over-engineering to a knowledgeable reviewer.
- Rejected: search is not the access pattern; Postgres fits honestly.

### Postgres + Elasticsearch (dual store)
- Pros: a more elaborate, "realistic" CQRS projection story.
- Cons: an extra stateful container and sync path that's off-thesis and adds
  operational weight for no functional gain here.
- Rejected: complexity not justified by the requirements.

### Single shared table, no read/write split
- Pros: simplest possible.
- Cons: demonstrates no CQRS; couples read shape to write shape.
- Rejected: misses an explicit goal of the project.

## Consequences
- A genuine write/read split and eventual-consistency story with no extra infra.
- The read projection is rebuildable by replaying `order_events`.
- Storage access is via `sqlc`-generated, type-safe queries (ADR-0007).
- Network isolation holds: `order-query` and `order-processor` reach Postgres;
  `order-ingest` does not.
- Schema/migration changes are an "ask first" boundary in `SPEC.md`.
