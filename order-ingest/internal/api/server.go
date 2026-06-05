// Package api exposes the HTTP surface of order-ingest: a validated PLACE
// endpoint and per-order transition endpoints. Each turns a request into an
// OrderCommand and publishes it. Transition legality is NOT checked here
// (order-ingest has no DB); order-processor validates against persisted state.
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"

	"google.golang.org/protobuf/types/known/timestamppb"

	orderv1 "github.com/mike-kostov/go-event-driven-orders/order-ingest/internal/genpb/order/v1"
)

// Producer publishes a command to Kafka.
type Producer interface {
	Produce(ctx context.Context, c *orderv1.OrderCommand) error
}

type Server struct {
	producer Producer
	log      *slog.Logger
}

func NewServer(p Producer, log *slog.Logger) *Server {
	return &Server{producer: p, log: log}
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", s.handlePlace)
	mux.Handle("POST /orders/{id}/confirm", s.transition(orderv1.CommandType_COMMAND_TYPE_CONFIRM))
	mux.Handle("POST /orders/{id}/prepare", s.transition(orderv1.CommandType_COMMAND_TYPE_PREPARE))
	mux.Handle("POST /orders/{id}/dispatch", s.transition(orderv1.CommandType_COMMAND_TYPE_DISPATCH))
	mux.Handle("POST /orders/{id}/deliver", s.transition(orderv1.CommandType_COMMAND_TYPE_DELIVER))
	mux.Handle("POST /orders/{id}/cancel", s.transition(orderv1.CommandType_COMMAND_TYPE_CANCEL))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	return mux
}

type itemRequest struct {
	SKU            string `json:"sku"`
	Name           string `json:"name"`
	Quantity       int32  `json:"quantity"`
	UnitPriceCents int64  `json:"unit_price_cents"`
}

type placeRequest struct {
	Customer string        `json:"customer"`
	Items    []itemRequest `json:"items"`
}

func (s *Server) handlePlace(w http.ResponseWriter, r *http.Request) {
	var req placeRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		http.Error(w, "invalid JSON body", http.StatusBadRequest)
		return
	}
	if len(req.Items) == 0 {
		http.Error(w, "order must have at least one item", http.StatusBadRequest)
		return
	}

	var total int64
	items := make([]*orderv1.OrderItem, 0, len(req.Items))
	for _, it := range req.Items {
		if it.SKU == "" || it.Quantity <= 0 || it.UnitPriceCents < 0 {
			http.Error(w, "each item needs a sku, quantity > 0, and unit_price_cents >= 0", http.StatusBadRequest)
			return
		}
		total += int64(it.Quantity) * it.UnitPriceCents
		items = append(items, &orderv1.OrderItem{
			Sku: it.SKU, Name: it.Name, Quantity: it.Quantity, UnitPriceCents: it.UnitPriceCents,
		})
	}

	orderID := newID()
	cmd := &orderv1.OrderCommand{
		EventId:    newID(),
		OrderId:    orderID,
		Type:       orderv1.CommandType_COMMAND_TYPE_PLACE,
		IssuedAt:   timestamppb.Now(),
		Items:      items,
		TotalCents: total,
		Customer:   req.Customer,
	}

	if err := s.producer.Produce(r.Context(), cmd); err != nil {
		s.log.Error("produce place", slog.Any("err", err))
		http.Error(w, "failed to enqueue order", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"order_id": orderID})
}

func (s *Server) transition(t orderv1.CommandType) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if id == "" {
			http.Error(w, "missing order id", http.StatusBadRequest)
			return
		}
		cmd := &orderv1.OrderCommand{
			EventId:  newID(),
			OrderId:  id,
			Type:     t,
			IssuedAt: timestamppb.Now(),
		}
		if err := s.producer.Produce(r.Context(), cmd); err != nil {
			s.log.Error("produce transition", slog.Any("err", err), slog.String("order_id", id))
			http.Error(w, "failed to enqueue command", http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"order_id": id, "command": t.String()})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// newID returns a random 128-bit hex identifier (no external dependency).
func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
