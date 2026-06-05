package order

import (
	"errors"
	"testing"
)

func TestNext(t *testing.T) {
	tests := []struct {
		name    string
		current State
		cmd     Command
		want    State
		wantErr bool
	}{
		// Happy path, one step at a time.
		{"place creates order", "", CmdPlace, StatePlaced, false},
		{"confirm from placed", StatePlaced, CmdConfirm, StateConfirmed, false},
		{"prepare from confirmed", StateConfirmed, CmdPrepare, StatePreparing, false},
		{"dispatch from preparing", StatePreparing, CmdDispatch, StateDispatched, false},
		{"deliver from dispatched", StateDispatched, CmdDeliver, StateDelivered, false},

		// Cancellation is allowed before dispatch.
		{"cancel from placed", StatePlaced, CmdCancel, StateCancelled, false},
		{"cancel from confirmed", StateConfirmed, CmdCancel, StateCancelled, false},
		{"cancel from preparing", StatePreparing, CmdCancel, StateCancelled, false},

		// Illegal transitions (these become DLQ poison).
		{"place on existing order", StatePlaced, CmdPlace, "", true},
		{"confirm on non-existent order", "", CmdConfirm, "", true},
		{"deliver before dispatch", StatePreparing, CmdDeliver, "", true},
		{"confirm twice", StateConfirmed, CmdConfirm, "", true},
		{"cancel after dispatch", StateDispatched, CmdCancel, "", true},
		{"cancel after delivered", StateDelivered, CmdCancel, "", true},
		{"any command from terminal", StateDelivered, CmdConfirm, "", true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Next(tc.current, tc.cmd)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Next(%q, %q) = %q, nil; want error", tc.current, tc.cmd, got)
				}
				if !errors.Is(err, ErrIllegalTransition) {
					t.Fatalf("Next(%q, %q) error = %v; want ErrIllegalTransition", tc.current, tc.cmd, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Next(%q, %q) unexpected error: %v", tc.current, tc.cmd, err)
			}
			if got != tc.want {
				t.Fatalf("Next(%q, %q) = %q; want %q", tc.current, tc.cmd, got, tc.want)
			}
		})
	}
}
