# ADR-0008: Client-driven lifecycle transitions

## Status
Accepted

## Date
2026-06-04

## Context
An order moves through `PLACED → CONFIRMED → PREPARING → DISPATCHED → DELIVERED`
(plus `CANCELLED`/`FAILED`). Something has to *drive* those transitions. The
choice affects the HTTP surface, the message contract, where validation lives,
and — importantly — how realistic the dead-letter "poison" is (ADR-0006).

## Decision
Transitions are **client-driven**. `order-ingest` exposes:

- `POST /orders` → emits a `PLACE` command;
- `POST /orders/{id}/{confirm,prepare,dispatch,deliver,cancel}` → emits the
  corresponding command.

Each emits an `OrderCommand` to the `orders` topic, keyed by `order_id`.
`order-ingest` does **not** check transition legality (it has no DB), so
transition endpoints return `202`. `order-processor` validates each command
against the order's *persisted* state via the state machine, applies legal
transitions, and **dead-letters illegal ones**.

## Alternatives Considered

### Processor auto-advances (timer/loop)
- Pros: the demo "moves" after a single `POST /orders`; fewer endpoints.
- Cons: the state machine never receives illegal input, so DLQ poison would have
  to be *manufactured* artificially; validation logic has nothing real to reject.
- Rejected: client-driven commands make both the state machine and the DLQ
  exercise real, meaningful input.

### Process straight to DELIVERED on PLACE
- Pros: simplest possible.
- Cons: no intermediate states, no per-transition validation, lifecycle is
  invisible — defeats the point of modelling a state machine.
- Rejected.

## Consequences
- State-machine validation is meaningful and unit-testable per `(state, command)`.
- **DLQ poison is realistic:** an illegal transition (e.g. DELIVER before
  DISPATCH) is the natural business-invalid message; `/admin/simulate` emits
  exactly these.
- More HTTP endpoints on `order-ingest`; transitions are asynchronous — the
  client observes the outcome via `GET /orders/{id}` (applied) or the message
  landing in `orders.DLT` (rejected).
- Commands are keyed by `order_id`. The `orders` topic uses **3 partitions** so
  all commands for one order land on one partition and are processed in order;
  `orders.DLT` uses 1 partition.
- The contract models an `OrderCommand` envelope, not just an `OrderPlaced`
  event (see ADR-0007).
