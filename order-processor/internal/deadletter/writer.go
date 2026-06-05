// Package deadletter publishes messages that could not be processed to the
// dead-letter topic, preserving the original key/value/headers and adding
// diagnostic headers (ADR-0006).
package deadletter

import (
	"context"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

type Writer struct {
	w *kafka.Writer
}

func NewWriter(brokers []string, topic string) *Writer {
	return &Writer{
		w: &kafka.Writer{
			Addr:                   kafka.TCP(brokers...),
			Topic:                  topic,
			Balancer:               &kafka.LeastBytes{},
			RequiredAcks:           kafka.RequireAll,
			AllowAutoTopicCreation: false,
			BatchTimeout:           10 * time.Millisecond, // flush quickly (default 1s)
		},
	}
}

// DeadLetter republishes m to the dead-letter topic with diagnostic headers.
// The original value bytes are preserved verbatim so a replay can re-emit them.
func (d *Writer) DeadLetter(ctx context.Context, m kafka.Message, cause error, attempts int) error {
	headers := append([]kafka.Header(nil), m.Headers...)
	headers = append(headers,
		kafka.Header{Key: "x-error", Value: []byte(cause.Error())},
		kafka.Header{Key: "x-attempts", Value: []byte(strconv.Itoa(attempts))},
		kafka.Header{Key: "x-original-topic", Value: []byte(m.Topic)},
		kafka.Header{Key: "x-original-partition", Value: []byte(strconv.Itoa(m.Partition))},
		kafka.Header{Key: "x-original-offset", Value: []byte(strconv.FormatInt(m.Offset, 10))},
		kafka.Header{Key: "x-failed-at", Value: []byte(time.Now().UTC().Format(time.RFC3339))},
	)
	return d.w.WriteMessages(ctx, kafka.Message{
		Key:     m.Key,
		Value:   m.Value,
		Headers: headers,
	})
}

func (d *Writer) Close() error { return d.w.Close() }
