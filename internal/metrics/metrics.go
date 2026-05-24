package metrics

import (
	"sync/atomic"
	"time"
)

// Collector defines the interface for metrics collection
type Collector interface {
	RecordIntentAdded(key string)
	RecordIntentCancelled(key string)
	RecordIntentTimeout(key string)
	RecordMatch(key string, intentCount int, latency time.Duration)
	RecordMatchDropped(key string) // Match dropped due to full buffer
	RecordQueueDepth(key string, depth int)
	RecordEventQueueDepth(depth int)
	GetSnapshot() Snapshot
}

// Snapshot represents a point-in-time view of metrics
type Snapshot struct {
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

// NoOpCollector is a no-op metrics collector for when metrics are disabled
type NoOpCollector struct{}

func (n *NoOpCollector) RecordIntentAdded(key string)                                   {}
func (n *NoOpCollector) RecordIntentCancelled(key string)                               {}
func (n *NoOpCollector) RecordIntentTimeout(key string)                                 {}
func (n *NoOpCollector) RecordMatch(key string, intentCount int, latency time.Duration) {}
func (n *NoOpCollector) RecordMatchDropped(key string)                                  {}
func (n *NoOpCollector) RecordQueueDepth(key string, depth int)                         {}
func (n *NoOpCollector) RecordEventQueueDepth(depth int)                                {}
func (n *NoOpCollector) GetSnapshot() Snapshot                                          { return Snapshot{} }

// AtomicCollector is a lock-free metrics collector using atomic operations
type AtomicCollector struct {
	intentsAdded      atomic.Uint64
	intentsCancelled  atomic.Uint64
	intentsTimedOut   atomic.Uint64
	matchesCreated    atomic.Uint64
	intentsMatched    atomic.Uint64
	matchesDropped    atomic.Uint64
	totalLatencyNs    atomic.Uint64
	currentQueueDepth atomic.Int64
	eventQueueDepth   atomic.Int64
}

func NewAtomicCollector() *AtomicCollector {
	return &AtomicCollector{}
}

func (a *AtomicCollector) RecordIntentAdded(key string) {
	a.intentsAdded.Add(1)
}

func (a *AtomicCollector) RecordIntentCancelled(key string) {
	a.intentsCancelled.Add(1)
}

func (a *AtomicCollector) RecordIntentTimeout(key string) {
	a.intentsTimedOut.Add(1)
}

func (a *AtomicCollector) RecordMatch(key string, intentCount int, latency time.Duration) {
	a.matchesCreated.Add(1)
	a.intentsMatched.Add(uint64(intentCount))
	a.totalLatencyNs.Add(uint64(latency.Nanoseconds()))
}

func (a *AtomicCollector) RecordMatchDropped(key string) {
	a.matchesDropped.Add(1)
}

func (a *AtomicCollector) RecordQueueDepth(key string, depth int) {
	a.currentQueueDepth.Store(int64(depth))
}

func (a *AtomicCollector) RecordEventQueueDepth(depth int) {
	a.eventQueueDepth.Store(int64(depth))
}

func (a *AtomicCollector) GetSnapshot() Snapshot {
	added := a.intentsAdded.Load()
	cancelled := a.intentsCancelled.Load()
	timedOut := a.intentsTimedOut.Load()
	matches := a.matchesCreated.Load()
	matched := a.intentsMatched.Load()
	dropped := a.matchesDropped.Load()
	totalLatency := a.totalLatencyNs.Load()

	var avgLatency uint64
	if matches > 0 {
		avgLatency = totalLatency / matches
	}

	return Snapshot{
		IntentsAdded:      added,
		IntentsCancelled:  cancelled,
		IntentsTimedOut:   timedOut,
		MatchesCreated:    matches,
		IntentsMatched:    matched,
		MatchesDropped:    dropped,
		AvgMatchLatencyNs: avgLatency,
		CurrentQueueDepth: int(a.currentQueueDepth.Load()),
		EventQueueDepth:   int(a.eventQueueDepth.Load()),
	}
}
