// Package order holds the order lifecycle state machine. It is pure domain
// logic: no I/O, no Kafka, no protobuf — the consume layer maps wire types onto
// these types and applies transitions.
package order

import (
	"errors"
	"fmt"
)

// State is a point in the order lifecycle. The zero value ("") means the order
// does not exist yet (only a PLACE command is valid from there).
type State string

const (
	StatePlaced     State = "PLACED"
	StateConfirmed  State = "CONFIRMED"
	StatePreparing  State = "PREPARING"
	StateDispatched State = "DISPATCHED"
	StateDelivered  State = "DELIVERED"
	StateCancelled  State = "CANCELLED"
)

// Command is a lifecycle command issued by a client.
type Command string

const (
	CmdPlace    Command = "PLACE"
	CmdConfirm  Command = "CONFIRM"
	CmdPrepare  Command = "PREPARE"
	CmdDispatch Command = "DISPATCH"
	CmdDeliver  Command = "DELIVER"
	CmdCancel   Command = "CANCEL"
)

// ErrIllegalTransition is returned when a command cannot be applied to the
// current state. It is a permanent (non-retryable) error: the consumer routes
// such messages to the dead-letter topic rather than retrying.
var ErrIllegalTransition = errors.New("illegal transition")

// transition records the states a non-PLACE command may be applied from and the
// state it moves the order into.
type transition struct {
	from []State
	to   State
}

var transitions = map[Command]transition{
	CmdConfirm:  {from: []State{StatePlaced}, to: StateConfirmed},
	CmdPrepare:  {from: []State{StateConfirmed}, to: StatePreparing},
	CmdDispatch: {from: []State{StatePreparing}, to: StateDispatched},
	CmdDeliver:  {from: []State{StateDispatched}, to: StateDelivered},
	CmdCancel:   {from: []State{StatePlaced, StateConfirmed, StatePreparing}, to: StateCancelled},
}

// Next returns the state an order enters after applying cmd while in current.
// For CmdPlace, current must be the zero State (the order must not exist).
// Any disallowed combination returns an error wrapping ErrIllegalTransition.
func Next(current State, cmd Command) (State, error) {
	if cmd == CmdPlace {
		if current != "" {
			return "", fmt.Errorf("%w: PLACE on existing order in state %q", ErrIllegalTransition, current)
		}
		return StatePlaced, nil
	}

	if current == "" {
		return "", fmt.Errorf("%w: %s on non-existent order", ErrIllegalTransition, cmd)
	}

	t, ok := transitions[cmd]
	if !ok {
		return "", fmt.Errorf("%w: unknown command %q", ErrIllegalTransition, cmd)
	}
	for _, f := range t.from {
		if current == f {
			return t.to, nil
		}
	}
	return "", fmt.Errorf("%w: %s not allowed from %s", ErrIllegalTransition, cmd, current)
}
