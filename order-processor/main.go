// Command order-processor consumes OrderCommands from Kafka and persists order
// state to Postgres (the write model + the read projection).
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

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mike-kostov/go-event-driven-orders/order-processor/internal/consume"
	"github.com/mike-kostov/go-event-driven-orders/order-processor/internal/deadletter"
	"github.com/mike-kostov/go-event-driven-orders/order-processor/internal/processor"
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
		dlqTopic = getenv("KAFKA_DLQ_TOPIC", "orders.DLT")
		group    = getenv("KAFKA_GROUP", "order-processor")
		dbURL    = getenv("DATABASE_URL", "postgres://orders:orders@postgres:5432/orders?sslmode=disable")
		httpAddr = getenv("HTTP_ADDR", ":8080")
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Error("create pgx pool", slog.Any("err", err))
		os.Exit(1)
	}
	defer pool.Close()

	srv := &http.Server{Addr: httpAddr, Handler: healthMux(pool)}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("health server", slog.Any("err", err))
		}
	}()

	dlq := deadletter.NewWriter(strings.Split(brokers, ","), dlqTopic)
	defer func() { _ = dlq.Close() }()

	handler := processor.NewHandler(pool, log)
	consumer := consume.New(strings.Split(brokers, ","), topic, group, handler, dlq, log)
	defer func() { _ = consumer.Close() }()

	log.Info("order-processor started",
		slog.String("brokers", brokers), slog.String("topic", topic),
		slog.String("dlq_topic", dlqTopic), slog.String("group", group))

	errCh := make(chan error, 1)
	go func() { errCh <- consumer.Run(ctx) }()

	select {
	case <-ctx.Done():
		log.Info("signal received, shutting down")
	case err := <-errCh:
		if err != nil {
			log.Error("consumer stopped", slog.Any("err", err))
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	log.Info("order-processor stopped")
}

func healthMux(pool *pgxpool.Pool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pool.Ping(ctx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}
