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
		brokers  = getenv("KAFKA_BROKERS", "kafka:9092")
		topic    = getenv("KAFKA_TOPIC", "orders")
		httpAddr = getenv("HTTP_ADDR", ":8080")
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	writer := produce.NewWriter(strings.Split(brokers, ","), topic)
	defer writer.Close()

	srv := &http.Server{
		Addr:    httpAddr,
		Handler: api.NewServer(writer, log).Routes(),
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
