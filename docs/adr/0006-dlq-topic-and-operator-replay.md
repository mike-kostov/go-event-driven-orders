# ADR-0006: Dead-letter topic with operator-triggered replay

## Status
Accepted

## Date
2026-06-04

## Context
Some messages can never succeed (malformed or business-invalid — "poison"), and
some fail transiently (Postgres briefly unavailable). Retrying a poison message
forever blocks its partition (head-of-line blocking) and stalls all messages
behind it. We need to keep partitions moving, never lose failed messages, and
have a deliberate recovery path.

## Decision
- **Transient errors:** simple bounded in-process retry with backoff.
- **Permanent errors or exhausted retries:** publish the message to a
  dead-letter topic **`orders.DLT`** (original key + value bytes unchanged, plus
  diagnostic headers: `x-error`, `x-attempts`, `x-original-topic`,
  `x-original-partition`, `x-original-offset`, `x-failed-at`), then commit the
  original offset so the partition keeps moving.
- **Replay is an operator action**, not automatic: `POST /admin/replay` on
  `order-ingest` drains `orders.DLT` and republishes to `orders`. Reprocessing is
  safe because of idempotency (ADR-0005). `order-ingest` is the only writer to
  `orders`, so replay naturally belongs there; `order-processor` never reads its
  own DLQ.

## Alternatives Considered

### Infinite in-place retry
- Pros: no DLQ needed.
- Cons: a single poison message blocks its partition indefinitely.
- Rejected: violates liveness; the whole reason a DLQ exists.

### Multi-tier retry topics (Confluent non-blocking pattern)
- Pros: retries never block the live partition; production-grade at scale.
- Cons: 3–4 extra topics and materially more code.
- Rejected for now: above the demo's altitude. Documented in the README as the
  "how this scales" path.

### Automatic replay of the DLQ
- Pros: hands-off recovery.
- Cons: re-injects poison into the same failure loop; replay must follow a *fix*.
- Rejected: replay is deliberately operator-triggered.

## Consequences
- Partitions never stall on poison; failed messages are preserved and inspectable
  with full diagnostic headers.
- Recovery is a conscious action after the root cause is fixed.
- `order-processor` is also a *producer* to `orders.DLT`; `order-ingest` reads
  `orders.DLT` only during replay (keeps each service's Kafka role coherent).
- The load/chaos scenario (`make chaos`) exercises this end to end.
- **Replay is bounded by a high-watermark snapshot.** A replay re-emits to
  `orders`, and a still-permanently-failing message is dead-lettered again
  *during* the same replay. If replay kept consuming, it would loop forever. So
  replay snapshots the dead-letter topic's end offset at the start and stops
  there — re-dead-lettered messages are left for a future, deliberate replay
  (run after the root cause is fixed).
