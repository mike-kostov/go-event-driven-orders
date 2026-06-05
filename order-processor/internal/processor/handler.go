// Package processor applies OrderCommands to Postgres: it validates each
// command with the order state machine and persists both the write model and
// the read projection in a single transaction. Processing is idempotent.
package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	orderv1 "github.com/mike-kostov/go-event-driven-orders/order-processor/internal/genpb/order/v1"
	"github.com/mike-kostov/go-event-driven-orders/order-processor/internal/order"
	"github.com/mike-kostov/go-event-driven-orders/order-processor/internal/store"
)

// Handler applies one OrderCommand at a time.
type Handler struct {
	pool *pgxpool.Pool
	log  *slog.Logger
}

func NewHandler(pool *pgxpool.Pool, log *slog.Logger) *Handler {
	return &Handler{pool: pool, log: log}
}

var commandByType = map[orderv1.CommandType]order.Command{
	orderv1.CommandType_COMMAND_TYPE_PLACE:    order.CmdPlace,
	orderv1.CommandType_COMMAND_TYPE_CONFIRM:  order.CmdConfirm,
	orderv1.CommandType_COMMAND_TYPE_PREPARE:  order.CmdPrepare,
	orderv1.CommandType_COMMAND_TYPE_DISPATCH: order.CmdDispatch,
	orderv1.CommandType_COMMAND_TYPE_DELIVER:  order.CmdDeliver,
	orderv1.CommandType_COMMAND_TYPE_CANCEL:   order.CmdCancel,
}

// mapCommand converts a wire command type to a domain command.
func mapCommand(t orderv1.CommandType) (order.Command, bool) {
	c, ok := commandByType[t]
	return c, ok
}

// viewItem is the JSON shape stored in order_view.items.
type viewItem struct {
	SKU            string `json:"sku"`
	Name           string `json:"name"`
	Quantity       int32  `json:"quantity"`
	UnitPriceCents int64  `json:"unit_price_cents"`
}

// Handle applies one command. A nil error means it was applied or was a
// duplicate (idempotent no-op). An error wrapping order.ErrIllegalTransition is
// permanent — the caller should dead-letter it. Any other error is transient.
func (h *Handler) Handle(ctx context.Context, c *orderv1.OrderCommand) error {
	cmd, ok := mapCommand(c.GetType())
	if !ok {
		return fmt.Errorf("%w: unknown command type %v", order.ErrIllegalTransition, c.GetType())
	}

	tx, err := h.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := store.New(tx)

	// Idempotency gate (ADR-0005): if we've seen this event, it's a no-op.
	exists, err := q.EventExists(ctx, c.GetEventId())
	if err != nil {
		return fmt.Errorf("event exists: %w", err)
	}
	if exists {
		h.log.Debug("duplicate event ignored", slog.String("event_id", c.GetEventId()))
		return nil
	}

	current := order.State("")
	switch st, err := q.GetOrderState(ctx, c.GetOrderId()); {
	case err == nil:
		current = order.State(st)
	case errors.Is(err, pgx.ErrNoRows):
		current = "" // order does not exist yet
	default:
		return fmt.Errorf("get order state: %w", err)
	}

	next, err := order.Next(current, cmd)
	if err != nil {
		return err // wraps ErrIllegalTransition → permanent
	}

	if _, err := q.InsertEvent(ctx, store.InsertEventParams{
		EventID:   c.GetEventId(),
		OrderID:   c.GetOrderId(),
		Type:      string(cmd),
		FromState: pgtype.Text{String: string(current), Valid: current != ""},
		ToState:   string(next),
	}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // raced duplicate; the ON CONFLICT backstop fired
		}
		return fmt.Errorf("insert event: %w", err)
	}

	if cmd == order.CmdPlace {
		if err := h.applyPlace(ctx, q, c, next); err != nil {
			return err
		}
	} else {
		if err := q.UpdateOrderState(ctx, store.UpdateOrderStateParams{
			OrderID: c.GetOrderId(), State: string(next),
		}); err != nil {
			return fmt.Errorf("update order state: %w", err)
		}
		if err := q.UpdateOrderViewState(ctx, store.UpdateOrderViewStateParams{
			OrderID: c.GetOrderId(), State: string(next), LastEventID: c.GetEventId(),
		}); err != nil {
			return fmt.Errorf("update view state: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

func (h *Handler) applyPlace(ctx context.Context, q *store.Queries, c *orderv1.OrderCommand, next order.State) error {
	if err := q.InsertOrder(ctx, store.InsertOrderParams{
		OrderID:    c.GetOrderId(),
		State:      string(next),
		Customer:   c.GetCustomer(),
		TotalCents: c.GetTotalCents(),
	}); err != nil {
		return fmt.Errorf("insert order: %w", err)
	}

	items := make([]viewItem, 0, len(c.GetItems()))
	for _, it := range c.GetItems() {
		if err := q.InsertOrderItem(ctx, store.InsertOrderItemParams{
			OrderID:        c.GetOrderId(),
			Sku:            it.GetSku(),
			Name:           it.GetName(),
			Quantity:       it.GetQuantity(),
			UnitPriceCents: it.GetUnitPriceCents(),
		}); err != nil {
			return fmt.Errorf("insert item: %w", err)
		}
		items = append(items, viewItem{
			SKU: it.GetSku(), Name: it.GetName(),
			Quantity: it.GetQuantity(), UnitPriceCents: it.GetUnitPriceCents(),
		})
	}

	itemsJSON, err := json.Marshal(items)
	if err != nil {
		return fmt.Errorf("marshal items: %w", err)
	}

	if err := q.InsertOrderView(ctx, store.InsertOrderViewParams{
		OrderID:     c.GetOrderId(),
		State:       string(next),
		Customer:    c.GetCustomer(),
		TotalCents:  c.GetTotalCents(),
		Items:       itemsJSON,
		LastEventID: c.GetEventId(),
	}); err != nil {
		return fmt.Errorf("insert view: %w", err)
	}
	return nil
}
