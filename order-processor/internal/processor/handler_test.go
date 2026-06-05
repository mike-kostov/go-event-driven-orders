package processor

import (
	"testing"

	orderv1 "github.com/mike-kostov/go-event-driven-orders/order-processor/internal/genpb/order/v1"
	"github.com/mike-kostov/go-event-driven-orders/order-processor/internal/order"
)

func TestMapCommand(t *testing.T) {
	tests := []struct {
		in   orderv1.CommandType
		want order.Command
		ok   bool
	}{
		{orderv1.CommandType_COMMAND_TYPE_PLACE, order.CmdPlace, true},
		{orderv1.CommandType_COMMAND_TYPE_CONFIRM, order.CmdConfirm, true},
		{orderv1.CommandType_COMMAND_TYPE_PREPARE, order.CmdPrepare, true},
		{orderv1.CommandType_COMMAND_TYPE_DISPATCH, order.CmdDispatch, true},
		{orderv1.CommandType_COMMAND_TYPE_DELIVER, order.CmdDeliver, true},
		{orderv1.CommandType_COMMAND_TYPE_CANCEL, order.CmdCancel, true},
		{orderv1.CommandType_COMMAND_TYPE_UNSPECIFIED, "", false},
		{orderv1.CommandType(99), "", false},
	}
	for _, tc := range tests {
		got, ok := mapCommand(tc.in)
		if got != tc.want || ok != tc.ok {
			t.Errorf("mapCommand(%v) = (%q, %v); want (%q, %v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}
