// Package consume runs the Kafka consume loop for order-processor: it reads
// OrderCommands, applies them via a Handler with bounded retry for transient
// errors, dead-letters permanent or exhausted ones, and commits offsets only
// after a message is accounted for (at-least-once, ADR-0005/0006).
package consume

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	orderv1 "github.com/mike-kostov/go-event-driven-orders/order-processor/internal/genpb/order/v1"
	"github.com/mike-kostov/go-event-driven-orders/order-processor/internal/order"
)

const (
	defaultMaxAttempts = 3
	defaultBackoff     = 200 * time.Millisecond
)

// Handler applies a decoded command. See processor.Handler.
type Handler interface {
	Handle(ctx context.Context, c *orderv1.OrderCommand) error
}

// DeadLetterer publishes a message that could not be processed.
type DeadLetterer interface {
	DeadLetter(ctx context.Context, m kafka.Message, cause error, attempts int) error
}

type Consumer struct {
	reader      *kafka.Reader
	handler     Handler
	dlq         DeadLetterer
	log         *slog.Logger
	maxAttempts int
	backoff     time.Duration
}

func New(brokers []string, topic, group string, handler Handler, dlq DeadLetterer, log *slog.Logger) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    topic,
		GroupID:  group,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	return &Consumer{
		reader:      r,
		handler:     handler,
		dlq:         dlq,
		log:         log,
		maxAttempts: defaultMaxAttempts,
		backoff:     defaultBackoff,
	}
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

		if err := c.dispatch(ctx, m); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			// The message could not be accounted for (dead-letter publish
			// failed). Do NOT commit — it will be redelivered.
			return err
		}

		// Commit only after the message is applied or dead-lettered.
		if err := c.reader.CommitMessages(ctx, m); err != nil {
			return fmt.Errorf("commit: %w", err)
		}
	}
}

// dispatch processes one message. It returns nil once the message is accounted
// for (applied, ignored as duplicate, or dead-lettered). It returns a non-nil
// error only when the message could not be safely handled (dead-letter publish
// failed), in which case the caller must not commit the offset.
func (c *Consumer) dispatch(ctx context.Context, m kafka.Message) error {
	var cmd orderv1.OrderCommand
	if err := proto.Unmarshal(m.Value, &cmd); err != nil {
		// Malformed payload is permanent — dead-letter immediately.
		return c.deadLetter(ctx, m, fmt.Errorf("unmarshal: %w", err), 1)
	}

	var lastErr error
	for attempt := 1; attempt <= c.maxAttempts; attempt++ {
		err := c.handler.Handle(ctx, &cmd)
		switch {
		case err == nil:
			c.log.Info("applied",
				slog.String("order_id", cmd.GetOrderId()),
				slog.String("type", cmd.GetType().String()))
			return nil
		case errors.Is(err, context.Canceled):
			return context.Canceled
		case errors.Is(err, order.ErrIllegalTransition):
			// Permanent — do not retry.
			return c.deadLetter(ctx, m, err, attempt)
		default:
			// Transient — retry after backoff.
			lastErr = err
			c.log.Warn("transient error, retrying",
				slog.Int("attempt", attempt),
				slog.Any("err", err),
				slog.String("order_id", cmd.GetOrderId()))
			if attempt < c.maxAttempts {
				select {
				case <-ctx.Done():
					return context.Canceled
				case <-time.After(c.backoff):
				}
			}
		}
	}
	// Transient retries exhausted.
	return c.deadLetter(ctx, m, lastErr, c.maxAttempts)
}

func (c *Consumer) deadLetter(ctx context.Context, m kafka.Message, cause error, attempts int) error {
	if err := c.dlq.DeadLetter(ctx, m, cause, attempts); err != nil {
		return fmt.Errorf("publish to dead-letter topic: %w", err)
	}
	c.log.Warn("dead-lettered",
		slog.String("reason", cause.Error()),
		slog.Int("attempts", attempts),
		slog.Int("partition", m.Partition),
		slog.Int64("offset", m.Offset))
	return nil
}
