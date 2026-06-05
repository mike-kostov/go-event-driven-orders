// Package api exposes the read-only HTTP surface of order-query, serving the
// denormalized order_view projection. It never touches Kafka.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mike-kostov/go-event-driven-orders/order-query/internal/store"
)

const (
	defaultLimit = 20
	maxLimit     = 100
)

type Server struct {
	pool *pgxpool.Pool
	q    *store.Queries
	log  *slog.Logger
}

func NewServer(pool *pgxpool.Pool, log *slog.Logger) *Server {
	return &Server{pool: pool, q: store.New(pool), log: log}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /orders/{id}", s.handleGet)
	mux.HandleFunc("GET /orders", s.handleList)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := s.pool.Ping(ctx); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

// orderResponse is the JSON shape returned to clients. Items is raw JSON so the
// JSONB column serializes as an array rather than base64-encoded bytes.
type orderResponse struct {
	OrderID     string          `json:"order_id"`
	State       string          `json:"state"`
	Customer    string          `json:"customer"`
	TotalCents  int64           `json:"total_cents"`
	Items       json.RawMessage `json:"items"`
	LastEventID string          `json:"last_event_id"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

func toResponse(v store.OrderView) orderResponse {
	items := v.Items
	if len(items) == 0 {
		items = []byte("[]")
	}
	return orderResponse{
		OrderID:     v.OrderID,
		State:       v.State,
		Customer:    v.Customer,
		TotalCents:  v.TotalCents,
		Items:       json.RawMessage(items),
		LastEventID: v.LastEventID,
		CreatedAt:   v.CreatedAt.Time,
		UpdatedAt:   v.UpdatedAt.Time,
	}
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	v, err := s.q.GetOrderView(r.Context(), id)
	if errors.Is(err, pgx.ErrNoRows) {
		http.Error(w, "order not found", http.StatusNotFound)
		return
	}
	if err != nil {
		s.log.Error("get order", slog.Any("err", err), slog.String("order_id", id))
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, toResponse(v))
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	limit, offset, err := pageParams(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var state pgtype.Text
	if st := r.URL.Query().Get("status"); st != "" {
		state = pgtype.Text{String: st, Valid: true}
	}

	rows, err := s.q.ListOrderViews(r.Context(), store.ListOrderViewsParams{
		Limit: limit, Offset: offset, State: state,
	})
	if err != nil {
		s.log.Error("list orders", slog.Any("err", err))
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	out := make([]orderResponse, 0, len(rows))
	for _, v := range rows {
		out = append(out, toResponse(v))
	}
	writeJSON(w, http.StatusOK, out)
}

func pageParams(r *http.Request) (limit, offset int32, err error) {
	limit, offset = defaultLimit, 0
	q := r.URL.Query()
	if v := q.Get("limit"); v != "" {
		n, e := strconv.Atoi(v)
		if e != nil || n < 1 || n > maxLimit {
			return 0, 0, errors.New("limit must be between 1 and 100")
		}
		limit = int32(n)
	}
	if v := q.Get("offset"); v != "" {
		n, e := strconv.Atoi(v)
		if e != nil || n < 0 {
			return 0, 0, errors.New("offset must be >= 0")
		}
		offset = int32(n)
	}
	return limit, offset, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
