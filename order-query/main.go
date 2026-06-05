// Command order-query serves the read-only order API backed by the order_view
// projection in Postgres. It does not touch Kafka.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mike-kostov/go-event-driven-orders/order-query/internal/api"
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

	srv := &http.Server{
		Addr:    httpAddr,
		Handler: api.NewServer(pool, log).Routes(),
	}

	go func() {
		log.Info("order-query started", slog.String("addr", httpAddr))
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
	log.Info("order-query stopped")
}
