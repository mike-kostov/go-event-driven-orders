package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

func newTestServer(t *testing.T) (http.Handler, *pgxpool.Pool) {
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

	srv := NewServer(pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return srv.Routes(), pool
}

func seedView(t *testing.T, pool *pgxpool.Pool, id, state string) {
	t.Helper()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO order_view (order_id, state, customer, total_cents, items, last_event_id)
		 VALUES ($1, $2, 'alice', 1500, '[{"sku":"PIZZA","name":"Margherita","quantity":1,"unit_price_cents":1500}]', $3)`,
		id, state, "evt-"+id)
	if err != nil {
		t.Fatalf("seed %s: %v", id, err)
	}
}

func TestGetOrder(t *testing.T) {
	h, pool := newTestServer(t)
	seedView(t, pool, "o1", "CONFIRMED")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders/o1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200. body=%s", rec.Code, rec.Body.String())
	}

	var got orderResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.OrderID != "o1" || got.State != "CONFIRMED" {
		t.Fatalf("got %+v; want o1/CONFIRMED", got)
	}
	// Items must be a JSON array, not a base64 string.
	var items []map[string]any
	if err := json.Unmarshal(got.Items, &items); err != nil {
		t.Fatalf("items not a JSON array: %v (%s)", err, got.Items)
	}
	if len(items) != 1 || items[0]["sku"] != "PIZZA" {
		t.Fatalf("items = %v; want one PIZZA", items)
	}
}

func TestGetOrder_NotFound(t *testing.T) {
	h, _ := newTestServer(t)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders/ghost", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d; want 404", rec.Code)
	}
}

func TestListOrders_AndStatusFilter(t *testing.T) {
	h, pool := newTestServer(t)
	seedView(t, pool, "a", "PLACED")
	seedView(t, pool, "b", "DELIVERED")
	seedView(t, pool, "c", "PLACED")

	// List all.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d", rec.Code)
	}
	var all []orderResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &all); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("listed %d; want 3", len(all))
	}

	// Filter by status=PLACED.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders?status=PLACED", nil))
	var placed []orderResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &placed); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(placed) != 2 {
		t.Fatalf("status=PLACED returned %d; want 2", len(placed))
	}
	for _, o := range placed {
		if o.State != "PLACED" {
			t.Fatalf("got state %q in PLACED filter", o.State)
		}
	}
}

func TestList_BadLimit(t *testing.T) {
	h, _ := newTestServer(t)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders?limit=999", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d; want 400", rec.Code)
	}
}
