// Package produce publishes OrderCommands to Kafka, keyed by order_id so all
// commands for one order land on the same partition (per-order ordering).
package produce

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	orderv1 "github.com/mike-kostov/go-event-driven-orders/order-ingest/internal/genpb/order/v1"
)

type Writer struct {
	w *kafka.Writer
}

func NewWriter(brokers []string, topic string) *Writer {
	return &Writer{
		w: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Topic:                  topic,
			Balancer:               &kafka.Hash{}, // hash(key) -> partition
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: false,
			BatchTimeout:           10 * time.Millisecond, // flush quickly (default 1s)
		},
	}
}

// Produce marshals and publishes a command, keyed by its order_id.
func (p *Writer) Produce(ctx context.Context, c *orderv1.OrderCommand) error {
	b, err := proto.Marshal(c)
	if err != nil {
		return fmt.Errorf("marshal command: %w", err)
	}
	return p.ProduceRaw(ctx, []byte(c.GetOrderId()), b)
}

// ProduceRaw publishes pre-encoded bytes with the given key. Used by replay to
// re-emit dead-lettered messages to the orders topic verbatim.
func (p *Writer) ProduceRaw(ctx context.Context, key, value []byte) error {
	return p.w.WriteMessages(ctx, kafka.Message{Key: key, Value: value})
}

func (p *Writer) Close() error { return p.w.Close() }
