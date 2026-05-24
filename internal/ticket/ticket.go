package ticket

import (
	"sync/atomic"

	"github.com/RoshanSharma11/matchloop/internal/events"
)

type Ticket interface {
	Cancel() bool
	ID() string
	Done() <-chan struct{}
}

// ticket is a handle to a submitted intent that allows cancellation
type ticket struct {
	id        string
	cancelCh  chan<- events.Event
	cancelled atomic.Bool
	doneCh    chan struct{}
}

// NewTicket creates a new cancellable ticket
func NewTicket(id string, cancelCh chan<- events.Event) Ticket {
	return &ticket{
		id:       id,
		cancelCh: cancelCh,
		doneCh:   make(chan struct{}),
	}
}

// Cancel attempts to cancel the intent associated with this ticket
// Returns true if cancellation event was sent, false if already cancelled
func (t *ticket) Cancel() bool {
	if t.cancelled.Swap(true) {
		return false // already cancelled
	}

	select {
	case t.cancelCh <- events.CancelEvent{IntentID: t.id}:
		return true
	default:
		// Channel full or closed - best effort
		return false
	}
}

// ID returns the intent ID
func (t *ticket) ID() string {
	return t.id
}

// Done returns a channel that's closed when the intent is matched or cancelled
func (t *ticket) Done() <-chan struct{} {
	return t.doneCh
}

// Complete marks the ticket as done (called by engine when intent is matched/cancelled)
func (t *ticket) Complete() {
	select {
	case <-t.doneCh:
		// already completed
	default:
		close(t.doneCh)
	}
}
