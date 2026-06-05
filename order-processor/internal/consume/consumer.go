// Package consume runs the Kafka consume loop for order-processor: it reads
// OrderCommands from the orders topic and applies them via a Handler, committing
// offsets only after each message is handled (at-least-once, ADR-0005).
package consume

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	orderv1 "github.com/mike-kostov/go-event-driven-orders/order-processor/internal/genpb/order/v1"
)

// Handler applies a decoded command. See processor.Handler.
type Handler interface {
	Handle(ctx context.Context, c *orderv1.OrderCommand) error
}

type Consumer struct {
	reader  *kafka.Reader
	handler Handler
	log     *slog.Logger
}

func New(brokers []string, topic, group string, handler Handler, log *slog.Logger) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  group,
		MinBytes: 1,
		MaxBytes: 10e6,
		// CommitInterval is intentionally 0: offsets are committed explicitly
		// via CommitMessages after the message is handled.
	})
	return &Consumer{reader: r, handler: handler, log: log}
}

func (c *Consumer) Close() error { return c.reader.Close() }

// Run consumes until ctx is cancelled or a fatal error occurs.
func (c *Consumer) Run(ctx context.Context) error {
	for {
		m, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
				return nil // graceful shutdown
			}
			return fmt.Errorf("fetch message: %w", err)
		}

		c.process(ctx, m)

		// Commit AFTER handling (at-least-once). Combined with idempotent writes
		// this yields effectively-once effects on the database (ADR-0005).
		if err := c.reader.CommitMessages(ctx, m); err != nil {
			return fmt.Errorf("commit: %w", err)
		}
	}
}

func (c *Consumer) process(ctx context.Context, m kafka.Message) {
	var cmd orderv1.OrderCommand
	if err := proto.Unmarshal(m.Value, &cmd); err != nil {
		// Malformed payload — permanent.
		// B2: log and ack to keep the partition moving.
		// C1 replaces this with dead-lettering to orders.DLT.
		c.log.Error("unmarshal failed (B2: acking; dead-letter wired in C1)",
			slog.Any("err", err), slog.Int64("offset", m.Offset))
		return
	}

	if err := c.handler.Handle(ctx, &cmd); err != nil {
		// B2: log and ack regardless of error class.
		// C1 replaces this with: bounded retry for transient errors and
		// dead-lettering for permanent ones (errors.Is(err, order.ErrIllegalTransition)).
		c.log.Warn("handle failed (B2: acking; retry+dead-letter wired in C1)",
			slog.Any("err", err),
			slog.String("event_id", cmd.GetEventId()),
			slog.String("order_id", cmd.GetOrderId()))
		return
	}

	c.log.Info("applied",
		slog.String("order_id", cmd.GetOrderId()),
		slog.String("type", cmd.GetType().String()))
}
