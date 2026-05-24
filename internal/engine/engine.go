package engine

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/RoshanSharma11/matchloop/internal/events"
	"github.com/RoshanSharma11/matchloop/internal/matcher"
	"github.com/RoshanSharma11/matchloop/internal/metrics"
	"github.com/RoshanSharma11/matchloop/internal/ticket"
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// Engine is the core matching engine with single-owner event loop
type Engine struct {
	cfg matchloop.Config

	// Event channels
	eventCh chan events.Event
	matchCh chan matchloop.Match

	// Shutdown coordination
	shutdownCh chan struct{}
	doneCh     chan struct{}
	state      atomic.Int32 // 0=running, 1=shuttingdown, 2=stopped

	// Metrics collection
	metrics metrics.Collector

	// Matcher algorithm
	matcher matcher.Matcher
}

const (
	stateRunning      = 0
	stateShuttingDown = 1
	stateStopped      = 2
)

var (
	ErrQueueFull = matchloop.ErrQueueFull
	ErrShutdown  = matchloop.ErrShutdown
)

// New creates a new matching engine
func New(cfg matchloop.Config) *Engine {
	// Apply defaults and validate
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		panic(err) // Configuration errors should be caught at initialization
	}

	var metricsCollector metrics.Collector
	if cfg.EnableMetrics {
		metricsCollector = metrics.NewAtomicCollector()
	} else {
		metricsCollector = &metrics.NoOpCollector{}
	}

	e := &Engine{
		cfg:        cfg,
		eventCh:    make(chan events.Event, cfg.EventBuffer),
		matchCh:    make(chan matchloop.Match, cfg.MatchBuffer),
		shutdownCh: make(chan struct{}),
		doneCh:     make(chan struct{}),
		metrics:    metricsCollector,
		matcher:    matcher.NewFIFOMatcher(cfg.GroupSize),
	}

	e.state.Store(stateRunning)

	return e
}

// Start begins the event loop in a goroutine
func (e *Engine) Start() {
	go e.Run()
}

// Join submits an intent to the matching engine
// Returns a ticket that can be used to cancel the intent
func (e *Engine) Join(intent matchloop.Intent) (ticket.Ticket, error) {
	if err := intent.Validate(); err != nil {
		return nil, err
	}

	if intent.Timestamp.IsZero() {
		intent.Timestamp = time.Now()
	}

	if e.state.Load() != stateRunning {
		return nil, ErrShutdown
	}

	// Try to send event with backpressure handling
	ev := events.JoinEvent{Intent: intent}

	select {
	case e.eventCh <- ev:
		t := ticket.NewTicket(intent.ID, e.eventCh)
		return t, nil
	default:
		return nil, ErrQueueFull
	}
}

// Matches returns the channel of matched intents
func (e *Engine) Matches() <-chan matchloop.Match {
	return e.matchCh
}

// Shutdown gracefully shuts down the engine
func (e *Engine) Shutdown(ctx context.Context) error {
	if !e.state.CompareAndSwap(stateRunning, stateShuttingDown) {
		// Already shutting down or stopped
		return nil
	}

	close(e.shutdownCh)

	// Wait for completion or context cancellation
	select {
	case <-e.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// GetMetrics returns a snapshot of current metrics
func (e *Engine) GetMetrics() matchloop.MetricsSnapshot {
	snapshot := e.metrics.GetSnapshot()
	return matchloop.MetricsSnapshot{
		IntentsAdded:      snapshot.IntentsAdded,
		IntentsCancelled:  snapshot.IntentsCancelled,
		IntentsTimedOut:   snapshot.IntentsTimedOut,
		MatchesCreated:    snapshot.MatchesCreated,
		IntentsMatched:    snapshot.IntentsMatched,
		MatchesDropped:    snapshot.MatchesDropped,
		AvgMatchLatencyNs: snapshot.AvgMatchLatencyNs,
		CurrentQueueDepth: snapshot.CurrentQueueDepth,
		EventQueueDepth:   snapshot.EventQueueDepth,
	}
}

// SetMatcher allows changing the matching algorithm
func (e *Engine) SetMatcher(m matcher.Matcher) {
	e.matcher = m
}
