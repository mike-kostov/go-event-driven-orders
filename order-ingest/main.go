// Command order-ingest accepts HTTP order/transition requests and publishes
// them as OrderCommands to Kafka. It does not touch the database.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mike-kostov/go-event-driven-orders/order-ingest/internal/api"
	"github.com/mike-kostov/go-event-driven-orders/order-ingest/internal/produce"
	"github.com/mike-kostov/go-event-driven-orders/order-ingest/internal/replay"
)

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	var (
		brokers     = getenv("KAFKA_BROKERS", "kafka:9092")
		topic       = getenv("KAFKA_TOPIC", "orders")
		dlqTopic    = getenv("KAFKA_DLQ_TOPIC", "orders.DLT")
		replayGroup = getenv("KAFKA_REPLAY_GROUP", "order-ingest-replay")
		httpAddr    = getenv("HTTP_ADDR", ":8080")
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	brokerList := strings.Split(brokers, ",")
	writer := produce.NewWriter(brokerList, topic)
	defer func() { _ = writer.Close() }()

	replayer := replay.New(brokerList, dlqTopic, replayGroup, writer, log)
	defer func() { _ = replayer.Close() }()

	srv := &http.Server{
		Addr:    httpAddr,
		Handler: api.NewServer(writer, replayer, log).Routes(),
	}

	go func() {
		log.Info("order-ingest started", slog.String("addr", httpAddr),
			slog.String("brokers", brokers), slog.String("topic", topic))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", slog.Any("err", err))
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("signal received, shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("order-ingest stopped")
}
