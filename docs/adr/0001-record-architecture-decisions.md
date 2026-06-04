# ADR-0001: Record architecture decisions

## Status
Accepted

## Date
2026-06-04

## Context
This project makes several non-obvious architectural choices (service isolation,
Kafka client, CQRS shape, delivery semantics, dead-lettering). Decisions made
only in conversation or visible only in code lose their *why*: future readers
(and agents) re-litigate settled questions and risk reversing deliberate
trade-offs. The repo is also a portfolio piece — the reasoning is part of what it
demonstrates.

## Decision
Record each significant decision as an Architecture Decision Record (ADR) in
`docs/adr/`, numbered sequentially, using the format: Status, Date, Context,
Decision, Alternatives Considered, Consequences. ADRs are immutable once
accepted — when a decision changes, add a new ADR that supersedes the old one
rather than editing history.

> Note: the `documentation-and-adrs` skill suggests `docs/decisions/`. We use
> `docs/adr/` (also a widely-used convention) to match the approved `SPEC.md`.

## Alternatives Considered

### No ADRs — rely on SPEC.md + README
- Pros: less to maintain.
- Cons: SPEC.md captures *what* we're building, not the rejected alternatives
  and trade-offs behind each choice; that context is exactly what's lost.
- Rejected: the decisions here are the interesting part of the project.

### ADRs written after implementation
- Pros: less up-front work.
- Cons: that's documentation of what happened, not a record of the reasoning at
  decision time; rationalizes rather than decides.
- Rejected: we write ADRs while the reasoning is fresh, before code.

## Consequences
- A `docs/adr/` directory is the canonical home for decision rationale.
- Each major choice gets a ~10-minute ADR that prevents hours of future re-debate.
- ADRs are referenced from the README and `SPEC.md`.
- The first batch (0002–0007) captures decisions already made in design discussion.
