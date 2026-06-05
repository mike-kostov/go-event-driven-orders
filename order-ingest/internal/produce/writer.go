// Package produce publishes OrderCommands to Kafka, keyed by order_id so all
// commands for one order land on the same partition (per-order ordering).
package produce

import (
	"context"
	"fmt"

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
		},
	}
}

// Produce marshals and publishes a command, keyed by its order_id.
func (p *Writer) Produce(ctx context.Context, c *orderv1.OrderCommand) error {
	b, err := proto.Marshal(c)
	if err != nil {
		return fmt.Errorf("marshal command: %w", err)
	}
	return p.w.WriteMessages(ctx, kafka.Message{
		Key:   []byte(c.GetOrderId()),
		Value: b,
	})
}

func (p *Writer) Close() error { return p.w.Close() }
