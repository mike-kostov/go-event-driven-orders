package consume

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	orderv1 "github.com/mike-kostov/go-event-driven-orders/order-processor/internal/genpb/order/v1"
	"github.com/mike-kostov/go-event-driven-orders/order-processor/internal/order"
)

// fakeHandler returns the configured errors in sequence, then nil.
type fakeHandler struct {
	errs  []error
	calls int
}

func (f *fakeHandler) Handle(context.Context, *orderv1.OrderCommand) error {
	i := f.calls
	f.calls++
	if i < len(f.errs) {
		return f.errs[i]
	}
	return nil
}

type fakeDLQ struct {
	count       int
	lastErr     error
	lastAttempt int
	failWith    error
}

func (f *fakeDLQ) DeadLetter(_ context.Context, _ kafka.Message, cause error, attempts int) error {
	if f.failWith != nil {
		return f.failWith
	}
	f.count++
	f.lastErr = cause
	f.lastAttempt = attempts
	return nil
}

func newTestConsumer(h Handler, dlq DeadLetterer) *Consumer {
	return &Consumer{
		handler:     h,
		dlq:         dlq,
		log:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		maxAttempts: 3,
		backoff:     time.Millisecond,
	}
}

func validMsg(t *testing.T) kafka.Message {
	t.Helper()
	b, err := proto.Marshal(&orderv1.OrderCommand{
		EventId: "e1", OrderId: "o1", Type: orderv1.CommandType_COMMAND_TYPE_PLACE,
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return kafka.Message{Topic: "orders", Partition: 0, Offset: 7, Value: b}
}

func TestDispatch_Success(t *testing.T) {
	h := &fakeHandler{}
	dlq := &fakeDLQ{}
	c := newTestConsumer(h, dlq)

	if err := c.dispatch(context.Background(), validMsg(t)); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if h.calls != 1 {
		t.Errorf("handler calls = %d; want 1", h.calls)
	}
	if dlq.count != 0 {
		t.Errorf("dlq count = %d; want 0", dlq.count)
	}
}

func TestDispatch_PermanentGoesToDLQWithoutRetry(t *testing.T) {
	h := &fakeHandler{errs: []error{fmt.Errorf("%w: deliver before dispatch", order.ErrIllegalTransition)}}
	dlq := &fakeDLQ{}
	c := newTestConsumer(h, dlq)

	if err := c.dispatch(context.Background(), validMsg(t)); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if h.calls != 1 {
		t.Errorf("handler calls = %d; want 1 (no retry on permanent)", h.calls)
	}
	if dlq.count != 1 || dlq.lastAttempt != 1 {
		t.Errorf("dlq count=%d attempt=%d; want 1/1", dlq.count, dlq.lastAttempt)
	}
}

func TestDispatch_TransientThenSuccess(t *testing.T) {
	transient := errors.New("db temporarily unavailable")
	h := &fakeHandler{errs: []error{transient, transient}} // 3rd call succeeds
	dlq := &fakeDLQ{}
	c := newTestConsumer(h, dlq)

	if err := c.dispatch(context.Background(), validMsg(t)); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if h.calls != 3 {
		t.Errorf("handler calls = %d; want 3", h.calls)
	}
	if dlq.count != 0 {
		t.Errorf("dlq count = %d; want 0 (recovered on retry)", dlq.count)
	}
}

func TestDispatch_TransientExhaustedGoesToDLQ(t *testing.T) {
	transient := errors.New("db down")
	h := &fakeHandler{errs: []error{transient, transient, transient, transient}}
	dlq := &fakeDLQ{}
	c := newTestConsumer(h, dlq)

	if err := c.dispatch(context.Background(), validMsg(t)); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if h.calls != 3 {
		t.Errorf("handler calls = %d; want 3 (maxAttempts)", h.calls)
	}
	if dlq.count != 1 || dlq.lastAttempt != 3 {
		t.Errorf("dlq count=%d attempt=%d; want 1/3", dlq.count, dlq.lastAttempt)
	}
}

func TestDispatch_MalformedGoesToDLQ(t *testing.T) {
	h := &fakeHandler{}
	dlq := &fakeDLQ{}
	c := newTestConsumer(h, dlq)

	bad := kafka.Message{Topic: "orders", Value: []byte{0xff, 0xff, 0xff, 0xff}}
	if err := c.dispatch(context.Background(), bad); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if h.calls != 0 {
		t.Errorf("handler calls = %d; want 0 (never decoded)", h.calls)
	}
	if dlq.count != 1 {
		t.Errorf("dlq count = %d; want 1", dlq.count)
	}
}

func TestDispatch_DLQPublishFailureReturnsError(t *testing.T) {
	h := &fakeHandler{errs: []error{fmt.Errorf("%w", order.ErrIllegalTransition)}}
	dlq := &fakeDLQ{failWith: errors.New("kafka unreachable")}
	c := newTestConsumer(h, dlq)

	// When dead-lettering fails, dispatch must return an error so the caller
	// does not commit the offset (no message loss).
	if err := c.dispatch(context.Background(), validMsg(t)); err == nil {
		t.Fatal("dispatch: want error when dead-letter publish fails, got nil")
	}
}
