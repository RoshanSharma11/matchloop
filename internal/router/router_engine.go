package router

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/RoshanSharma11/matchloop/internal/engine"
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

// RouterEngine wraps multiple engines with a router for horizontal scaling
// Provides the same interface as a single engine but distributes load across N engines
type RouterEngine struct {
	router  *HashRouter
	engines []*engine.Engine

	// Aggregated match channel
	matchCh chan matchloop.Match

	// Shutdown coordination
	shutdownCh chan struct{}
	doneCh     chan struct{}
	state      atomic.Int32 // 0=running, 1=shuttingdown, 2=stopped

	// Wait group for match aggregation goroutines
	matchWg sync.WaitGroup
}

const (
	stateRunning      = 0
	stateShuttingDown = 1
	stateStopped      = 2
)

// NewRouterEngine creates a new multi-engine router
// Each engine gets its own configuration and operates independently
func NewRouterEngine(cfg matchloop.Config, numEngines int) *RouterEngine {
	if numEngines < 1 {
		panic("router: must have at least 1 engine")
	}

	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		panic(fmt.Sprintf("router: invalid config: %v", err))
	}

	engines := make([]*engine.Engine, numEngines)
	for i := 0; i < numEngines; i++ {
		engines[i] = engine.New(cfg)
	}

	re := &RouterEngine{
		router:     NewHashRouter(engines),
		engines:    engines,
		matchCh:    make(chan matchloop.Match, cfg.MatchBuffer*numEngines),
		shutdownCh: make(chan struct{}),
		doneCh:     make(chan struct{}),
	}

	re.state.Store(stateRunning)

	return re
}

// Start begins all engine event loops and match aggregation
func (re *RouterEngine) Start() {
	for i, eng := range re.engines {
		eng.Start()

		// Start match aggregation goroutine for this engine
		re.matchWg.Add(1)
		go re.aggregateMatches(i, eng)
	}
}

// aggregateMatches forwards matches from one engine to the aggregated channel
func (re *RouterEngine) aggregateMatches(engineID int, eng *engine.Engine) {
	defer re.matchWg.Done()

	for match := range eng.Matches() {
		select {
		case re.matchCh <- match:
		case <-re.shutdownCh:
			return
		}
	}
}

// Join submits an intent to the appropriate engine based on routing
func (re *RouterEngine) Join(intent matchloop.Intent) (matchloop.Ticket, error) {
	if re.state.Load() != stateRunning {
		return nil, matchloop.ErrShutdown
	}

	eng := re.router.Route(intent)

	return eng.Join(intent)
}

// Matches returns the aggregated match channel
func (re *RouterEngine) Matches() <-chan matchloop.Match {
	return re.matchCh
}

// Shutdown gracefully shuts down all engines
func (re *RouterEngine) Shutdown(ctx context.Context) error {
	if !re.state.CompareAndSwap(stateRunning, stateShuttingDown) {
		// Already shutting down or stopped
		return nil
	}

	// Signal shutdown to aggregation goroutines
	close(re.shutdownCh)

	// Shutdown all engines in parallel
	var wg sync.WaitGroup
	errCh := make(chan error, len(re.engines))

	for _, eng := range re.engines {
		wg.Add(1)
		go func(e *engine.Engine) {
			defer wg.Done()
			if err := e.Shutdown(ctx); err != nil {
				errCh <- err
			}
		}(eng)
	}

	// Wait for all engines to shutdown
	doneCh := make(chan struct{})
	go func() {
		wg.Wait()
		close(doneCh)
	}()

	select {
	case <-doneCh:
	case <-ctx.Done():
		close(errCh)
		return ctx.Err()
	}

	re.matchWg.Wait()

	close(re.matchCh)

	re.state.Store(stateStopped)
	close(re.doneCh)

	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}

	return nil
}

// GetMetrics returns aggregated metrics from all engines
func (re *RouterEngine) GetMetrics() matchloop.MetricsSnapshot {
	var snapshot matchloop.MetricsSnapshot

	for _, eng := range re.engines {
		s := eng.GetMetrics()
		snapshot.IntentsAdded += s.IntentsAdded
		snapshot.IntentsCancelled += s.IntentsCancelled
		snapshot.IntentsTimedOut += s.IntentsTimedOut
		snapshot.MatchesCreated += s.MatchesCreated
		snapshot.IntentsMatched += s.IntentsMatched
		snapshot.MatchesDropped += s.MatchesDropped
		snapshot.CurrentQueueDepth += s.CurrentQueueDepth
		snapshot.EventQueueDepth += s.EventQueueDepth

		// Average latency - weighted by number of matches
		if s.MatchesCreated > 0 {
			snapshot.AvgMatchLatencyNs = (snapshot.AvgMatchLatencyNs*snapshot.MatchesCreated + s.AvgMatchLatencyNs*s.MatchesCreated) /
				(snapshot.MatchesCreated + s.MatchesCreated)
		}
	}

	return snapshot
}

// GetEngineMetrics returns metrics for each individual engine
func (re *RouterEngine) GetEngineMetrics() []matchloop.MetricsSnapshot {
	snapshots := make([]matchloop.MetricsSnapshot, len(re.engines))
	for i, eng := range re.engines {
		snapshots[i] = eng.GetMetrics()
	}
	return snapshots
}

// EngineCount returns the number of engines
func (re *RouterEngine) EngineCount() int {
	return len(re.engines)
}

// Router returns the underlying router (for testing)
func (re *RouterEngine) Router() *HashRouter {
	return re.router
}
