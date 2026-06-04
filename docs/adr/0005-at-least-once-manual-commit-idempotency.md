# ADR-0005: At-least-once delivery with manual commit and ON CONFLICT idempotency

## Status
Accepted

## Date
2026-06-04

## Context
`order-processor` consumes from Kafka and writes to Postgres. Two failure modes
must be handled correctly: a crash between reading a message and persisting its
effect (risking message *loss*), and redelivery of an already-processed message
(risking *duplicates*). Replay (ADR-0006) deliberately reprocesses messages, so
duplicate delivery is not an edge case — it is expected.

## Decision
Use **at-least-once** delivery with two reinforcing mechanisms:

1. **Manual offset commit after the effect.** `order-processor` fetches without
   auto-commit and commits the offset only *after* the Postgres write (or the
   dead-letter, per ADR-0006) succeeds.
2. **Idempotent writes** via `INSERT ... ON CONFLICT DO NOTHING` keyed on the
   event/business key, so reprocessing the same event is a no-op.

Together these give **effectively-once effects** on the database.

## Alternatives Considered

### Auto-commit offsets
- Pros: simplest; less code.
- Cons: if the process dies after the commit but before the write, the message
  is lost. Violates the no-loss success criterion.
- Rejected: unacceptable for the correctness story.

### Exactly-once via Kafka transactions
- Pros: strongest semantics on paper.
- Cons: significant complexity; limited/awkward support in kafka-go; overkill
  for a demo and harder to read.
- Rejected: manual-commit + idempotent write achieves effectively-once *effects*
  far more simply.

### Dedicated `processed_events` dedup table instead of ON CONFLICT
- Pros: explicit, easy to demonstrate "look, dedupe".
- Cons: extra write and lookup per message; more moving parts.
- Rejected: `ON CONFLICT` on the business key is simpler and sufficient
  (chosen in design discussion).

## Consequences
- No message loss across a processor crash; redelivery is absorbed.
- **Replay becomes safe** — re-emitting a DLT message that already succeeded is a
  no-op (enables ADR-0006).
- Requires designing meaningful unique keys on the write tables.
- Some duplicate processing *work* may occur; only the *effect* is deduplicated.
- Verified by an integration test (same event twice → one row).
