package processor

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	orderv1 "github.com/mike-kostov/go-event-driven-orders/order-processor/internal/genpb/order/v1"
	"github.com/mike-kostov/go-event-driven-orders/order-processor/internal/order"
)

// newTestPool starts a throwaway Postgres with the schema loaded from the real
// migration, and returns a connected pool. Skipped in -short mode.
func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in -short mode")
	}
	ctx := context.Background()

	pg, err := postgres.Run(ctx, "postgres:16",
		postgres.WithInitScripts("../../../db/migrations/000001_init.up.sql"),
		postgres.WithDatabase("orders"),
		postgres.WithUsername("orders"),
		postgres.WithPassword("orders"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = pg.Terminate(ctx) })

	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func newHandler(pool *pgxpool.Pool) *Handler {
	return NewHandler(pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func placeCmd(orderID, eventID string) *orderv1.OrderCommand {
	return &orderv1.OrderCommand{
		EventId:    eventID,
		OrderId:    orderID,
		Type:       orderv1.CommandType_COMMAND_TYPE_PLACE,
		Customer:   "alice",
		TotalCents: 1500,
		Items: []*orderv1.OrderItem{
			{Sku: "PIZZA", Name: "Margherita", Quantity: 1, UnitPriceCents: 1500},
		},
	}
}

func transitionCmd(orderID, eventID string, t orderv1.CommandType) *orderv1.OrderCommand {
	return &orderv1.OrderCommand{EventId: eventID, OrderId: orderID, Type: t}
}

func TestHandle_PlaceThenConfirm(t *testing.T) {
	pool := newTestPool(t)
	h := newHandler(pool)
	ctx := context.Background()

	if err := h.Handle(ctx, placeCmd("o1", "e1")); err != nil {
		t.Fatalf("place: %v", err)
	}
	if err := h.Handle(ctx, transitionCmd("o1", "e2", orderv1.CommandType_COMMAND_TYPE_CONFIRM)); err != nil {
		t.Fatalf("confirm: %v", err)
	}

	var state string
	var itemsJSON []byte
	if err := pool.QueryRow(ctx,
		"SELECT state, items FROM order_view WHERE order_id=$1", "o1").Scan(&state, &itemsJSON); err != nil {
		t.Fatalf("query view: %v", err)
	}
	if state != "CONFIRMED" {
		t.Fatalf("state = %q; want CONFIRMED", state)
	}
	var items []viewItem
	if err := json.Unmarshal(itemsJSON, &items); err != nil {
		t.Fatalf("unmarshal items: %v", err)
	}
	if len(items) != 1 || items[0].SKU != "PIZZA" {
		t.Fatalf("items = %+v; want one PIZZA", items)
	}
}

func TestHandle_Idempotent(t *testing.T) {
	pool := newTestPool(t)
	h := newHandler(pool)
	ctx := context.Background()

	cmd := placeCmd("o2", "dup-event")
	if err := h.Handle(ctx, cmd); err != nil {
		t.Fatalf("first: %v", err)
	}
	if err := h.Handle(ctx, cmd); err != nil { // same event_id again
		t.Fatalf("second (should be no-op): %v", err)
	}

	for _, q := range []struct {
		sql  string
		want int
	}{
		{"SELECT count(*) FROM orders WHERE order_id='o2'", 1},
		{"SELECT count(*) FROM order_events WHERE order_id='o2'", 1},
		{"SELECT count(*) FROM order_items WHERE order_id='o2'", 1},
	} {
		var n int
		if err := pool.QueryRow(ctx, q.sql).Scan(&n); err != nil {
			t.Fatalf("count: %v", err)
		}
		if n != q.want {
			t.Fatalf("%q = %d; want %d", q.sql, n, q.want)
		}
	}
}

func TestHandle_IllegalTransitionIsPermanent(t *testing.T) {
	pool := newTestPool(t)
	h := newHandler(pool)
	ctx := context.Background()

	// CONFIRM a non-existent order — illegal.
	err := h.Handle(ctx, transitionCmd("ghost", "e1", orderv1.CommandType_COMMAND_TYPE_CONFIRM))
	if !errors.Is(err, order.ErrIllegalTransition) {
		t.Fatalf("err = %v; want ErrIllegalTransition", err)
	}

	// Nothing should have been written.
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM order_events").Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Fatalf("order_events count = %d; want 0", n)
	}
}
