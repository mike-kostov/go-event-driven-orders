// Package replay drains the dead-letter topic and re-emits each message to the
// orders topic for reprocessing. It is driven by an operator (POST /admin/replay),
// not automatically (ADR-0006). Reprocessing is safe because the processor is
// idempotent (ADR-0005).
package replay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
)

// drainTimeout bounds how long we wait for the next dead-letter message.
const drainTimeout = 2 * time.Second

// RawProducer publishes pre-encoded bytes to the orders topic.
type RawProducer interface {
	ProduceRaw(ctx context.Context, key, value []byte) error
}

type Replayer struct {
	brokers  []string
	dlqTopic string
	group    string
	prod     RawProducer
	log      *slog.Logger
}

func New(brokers []string, dlqTopic, group string, prod RawProducer, log *slog.Logger) *Replayer {
	return &Replayer{brokers: brokers, dlqTopic: dlqTopic, group: group, prod: prod, log: log}
}

func (r *Replayer) Close() error { return nil }

// Replay re-emits dead-letter messages to the orders topic and returns the count
// replayed. It snapshots the dead-letter topic's high watermark at the start and
// stops there, so messages that are re-dead-lettered *during* this replay (e.g.
// still-permanently-failing ones) are NOT picked up — that would loop forever.
// Replay is bounded and operator-triggered: run it after fixing the root cause.
func (r *Replayer) Replay(ctx context.Context) (int, error) {
	last, err := r.highWatermark(ctx)
	if err != nil {
		return 0, fmt.Errorf("read high watermark: %w", err)
	}
	if last == 0 {
		return 0, nil // nothing in the dead-letter topic
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  r.brokers,
		Topic:    r.dlqTopic,
		GroupID:  r.group, // committed offsets => each replay resumes where the last left off
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer func() { _ = reader.Close() }()

	n := 0
	for {
		fetchCtx, cancel := context.WithTimeout(ctx, drainTimeout)
		m, err := reader.FetchMessage(fetchCtx)
		cancel()

		if errors.Is(err, context.DeadlineExceeded) {
			return n, nil // no more messages within the window
		}
		if err != nil {
			return n, fmt.Errorf("fetch dead-letter: %w", err)
		}
		if m.Offset >= last {
			// Reached the snapshot boundary; this and later messages were
			// produced during (or after) this replay. Leave them uncommitted.
			return n, nil
		}

		if err := r.prod.ProduceRaw(ctx, m.Key, m.Value); err != nil {
			return n, fmt.Errorf("republish: %w", err)
		}
		if err := reader.CommitMessages(ctx, m); err != nil {
			return n, fmt.Errorf("commit replay offset: %w", err)
		}
		n++
		r.log.Info("replayed message", slog.Int64("dlq_offset", m.Offset))

		if m.Offset == last-1 {
			return n, nil // replayed the last pre-snapshot message
		}
	}
}

// highWatermark returns the next offset to be written to the (single-partition)
// dead-letter topic — i.e. the number of messages currently in it.
func (r *Replayer) highWatermark(ctx context.Context) (int64, error) {
	conn, err := kafka.DialLeader(ctx, "tcp", r.brokers[0], r.dlqTopic, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = conn.Close() }()
	return conn.ReadLastOffset()
}
