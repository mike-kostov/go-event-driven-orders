# ADR-0003: Use segmentio/kafka-go over confluent-kafka-go

## Status
Accepted

## Date
2026-06-04

## Context
The producer and consumer need a Kafka client for Go. The repo's primary value
is being easy to clone, build, and run (`docker compose up`), and to produce
small, static service images. The two mainstream choices have very different
build and ergonomic profiles.

## Decision
Use `github.com/segmentio/kafka-go` — a pure-Go client. It needs no C toolchain,
builds with `CGO_ENABLED=0` into a static binary, and ships in a tiny
scratch/distroless image. Its API is idiomatic and readable, which suits a demo
whose code is meant to be read.

## Alternatives Considered

### confluent-kafka-go
- Pros: the Confluent-blessed client; higher throughput ceiling; first-class
  Schema Registry / Avro integration; closest to many production setups.
- Cons: cgo wrapper over librdkafka — needs a C toolchain, complicates Alpine
  images and cross-compilation; lower-level, more boilerplate.
- Rejected: the build friction works against clone-and-run, and we deliberately
  avoid a Schema Registry (ADR-0007). Revisit if librdkafka tuning or tight SR
  integration is ever needed.

### franz-go (twmb/franz-go)
- Pros: high-performance pure Go; very complete protocol support.
- Cons: richer, lower-level API than needed; more surface area to explain.
- Rejected: more than the demo needs; kafka-go is simpler to read.

## Consequences
- Static, CGO-free binaries and minimal images; trivial cross-platform builds.
- Simpler, more readable produce/consume code.
- No built-in Schema Registry support — acceptable given ADR-0007's
  protobuf-without-registry contract approach.
- Manual offset commit (ADR-0005) and a hand-rolled DLQ producer (ADR-0006) are
  written explicitly against kafka-go's `Reader`/`Writer`.
