package api

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	orderv1 "github.com/mike-kostov/go-event-driven-orders/order-ingest/internal/genpb/order/v1"
)

type fakeProducer struct {
	got []*orderv1.OrderCommand
	err error
}

func (f *fakeProducer) Produce(_ context.Context, c *orderv1.OrderCommand) error {
	if f.err != nil {
		return f.err
	}
	f.got = append(f.got, c)
	return nil
}

type fakeReplayer struct {
	n      int
	err    error
	called bool
}

func (f *fakeReplayer) Replay(context.Context) (int, error) {
	f.called = true
	return f.n, f.err
}

func newTestServer(p Producer) http.Handler {
	return NewServer(p, &fakeReplayer{}, slog.New(slog.NewTextHandler(io.Discard, nil))).Routes()
}

func newTestServerWithReplayer(p Producer, rp Replayer) http.Handler {
	return NewServer(p, rp, slog.New(slog.NewTextHandler(io.Discard, nil))).Routes()
}

func do(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestPlace_Valid(t *testing.T) {
	fp := &fakeProducer{}
	h := newTestServer(fp)

	body := `{"customer":"alice","items":[{"sku":"PIZZA","name":"Margherita","quantity":2,"unit_price_cents":1500}]}`
	rec := do(t, h, http.MethodPost, "/orders", body)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d; want 202. body=%s", rec.Code, rec.Body.String())
	}
	if len(fp.got) != 1 {
		t.Fatalf("produced %d commands; want 1", len(fp.got))
	}
	cmd := fp.got[0]
	if cmd.GetType() != orderv1.CommandType_COMMAND_TYPE_PLACE {
		t.Errorf("type = %v; want PLACE", cmd.GetType())
	}
	if cmd.GetOrderId() == "" || cmd.GetEventId() == "" {
		t.Errorf("order_id/event_id must be set: %+v", cmd)
	}
	if cmd.GetTotalCents() != 3000 { // 2 * 1500, computed server-side
		t.Errorf("total_cents = %d; want 3000", cmd.GetTotalCents())
	}
	if len(cmd.GetItems()) != 1 || cmd.GetItems()[0].GetSku() != "PIZZA" {
		t.Errorf("items = %+v; want one PIZZA", cmd.GetItems())
	}
}

func TestPlace_MalformedJSON(t *testing.T) {
	fp := &fakeProducer{}
	h := newTestServer(fp)
	rec := do(t, h, http.MethodPost, "/orders", `{not json`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d; want 400", rec.Code)
	}
	if len(fp.got) != 0 {
		t.Fatalf("produced %d commands; want 0 (nothing on bad input)", len(fp.got))
	}
}

func TestPlace_NoItems(t *testing.T) {
	fp := &fakeProducer{}
	h := newTestServer(fp)
	rec := do(t, h, http.MethodPost, "/orders", `{"customer":"bob","items":[]}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d; want 400", rec.Code)
	}
	if len(fp.got) != 0 {
		t.Fatalf("produced %d; want 0", len(fp.got))
	}
}

func TestTransition_Emitted(t *testing.T) {
	fp := &fakeProducer{}
	h := newTestServer(fp)
	rec := do(t, h, http.MethodPost, "/orders/order-123/confirm", "")
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d; want 202", rec.Code)
	}
	if len(fp.got) != 1 {
		t.Fatalf("produced %d; want 1", len(fp.got))
	}
	cmd := fp.got[0]
	if cmd.GetType() != orderv1.CommandType_COMMAND_TYPE_CONFIRM {
		t.Errorf("type = %v; want CONFIRM", cmd.GetType())
	}
	if cmd.GetOrderId() != "order-123" {
		t.Errorf("order_id = %q; want order-123", cmd.GetOrderId())
	}
}

func TestProduceError_500(t *testing.T) {
	fp := &fakeProducer{err: io.ErrClosedPipe}
	h := newTestServer(fp)
	rec := do(t, h, http.MethodPost, "/orders",
		`{"customer":"x","items":[{"sku":"A","name":"a","quantity":1,"unit_price_cents":1}]}`)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d; want 500", rec.Code)
	}
}

func TestSimulate_AllGood(t *testing.T) {
	fp := &fakeProducer{}
	h := newTestServer(fp)
	rec := do(t, h, http.MethodPost, "/admin/simulate", `{"count":5,"poison_pct":0}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d; want 202", rec.Code)
	}
	if len(fp.got) != 5 {
		t.Fatalf("produced %d; want 5", len(fp.got))
	}
	for _, c := range fp.got {
		if c.GetType() != orderv1.CommandType_COMMAND_TYPE_PLACE {
			t.Errorf("poison_pct=0 should produce only PLACE, got %v", c.GetType())
		}
	}
}

func TestSimulate_AllPoison(t *testing.T) {
	fp := &fakeProducer{}
	h := newTestServer(fp)
	rec := do(t, h, http.MethodPost, "/admin/simulate", `{"count":5,"poison_pct":100}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d; want 202", rec.Code)
	}
	if len(fp.got) != 5 {
		t.Fatalf("produced %d; want 5", len(fp.got))
	}
	for _, c := range fp.got {
		if c.GetType() != orderv1.CommandType_COMMAND_TYPE_DELIVER {
			t.Errorf("poison_pct=100 should produce only DELIVER, got %v", c.GetType())
		}
	}
}

func TestSimulate_BadPoisonPct(t *testing.T) {
	fp := &fakeProducer{}
	h := newTestServer(fp)
	rec := do(t, h, http.MethodPost, "/admin/simulate", `{"count":5,"poison_pct":150}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d; want 400", rec.Code)
	}
}

func TestReplay(t *testing.T) {
	rp := &fakeReplayer{n: 7}
	h := newTestServerWithReplayer(&fakeProducer{}, rp)
	rec := do(t, h, http.MethodPost, "/admin/replay", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200", rec.Code)
	}
	if !rp.called {
		t.Fatal("replayer was not called")
	}
	if !strings.Contains(rec.Body.String(), `"replayed":7`) {
		t.Fatalf("body = %s; want replayed:7", rec.Body.String())
	}
}
