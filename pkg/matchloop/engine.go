package matchloop

import (
	"context"
)

// Engine is the public interface for the matching engine
type Engine interface {
	// Start begins the event loop
	Start()

	// Join submits an intent to be matched
	// Returns a Ticket for cancellation and error if submission failed
	Join(intent Intent) (Ticket, error)

	// Matches returns a channel of successful matches
	Matches() <-chan Match

	// Shutdown gracefully stops the engine
	Shutdown(ctx context.Context) error

	// GetMetrics returns current performance metrics
	GetMetrics() MetricsSnapshot
}

// Ticket allows cancellation of submitted intents
type Ticket interface {
	// Cancel attempts to cancel the intent
	// Returns true if cancellation was successful
	Cancel() bool

	// ID returns the intent identifier
	ID() string

	// Done returns a channel that closes when intent is matched or cancelled
	Done() <-chan struct{}
}

// MetricsSnapshot provides observability into engine performance
type MetricsSnapshot struct {
	IntentsAdded      uint64
	IntentsCancelled  uint64
	IntentsTimedOut   uint64
	MatchesCreated    uint64
	IntentsMatched    uint64
	MatchesDropped    uint64 // Matches dropped due to full buffer
	AvgMatchLatencyNs uint64
	CurrentQueueDepth int
	EventQueueDepth   int
}
